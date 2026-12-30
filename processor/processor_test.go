package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonparser"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	"github.com/rudderlabs/rudder-server/admin"
	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/enterprise/activationrecords"
	"github.com/rudderlabs/rudder-server/enterprise/trackedusers"
	"github.com/rudderlabs/rudder-server/internal/enricher"
	"github.com/rudderlabs/rudder-server/jobsdb"
	mocksBackendConfig "github.com/rudderlabs/rudder-server/mocks/backend-config"
	mocksJobsDB "github.com/rudderlabs/rudder-server/mocks/jobsdb"
	mockDedup "github.com/rudderlabs/rudder-server/mocks/services/dedup"
	mockFeatures "github.com/rudderlabs/rudder-server/mocks/services/transformer"
	mockreportingtypes "github.com/rudderlabs/rudder-server/mocks/utils/types"
	"github.com/rudderlabs/rudder-server/processor/eventfilter"
	"github.com/rudderlabs/rudder-server/processor/isolation"
	"github.com/rudderlabs/rudder-server/processor/transformer"
	"github.com/rudderlabs/rudder-server/processor/types"
	destinationdebugger "github.com/rudderlabs/rudder-server/services/debugger/destination"
	transformationdebugger "github.com/rudderlabs/rudder-server/services/debugger/transformation"
	"github.com/rudderlabs/rudder-server/services/dedup"
	"github.com/rudderlabs/rudder-server/services/fileuploader"
	"github.com/rudderlabs/rudder-server/services/rmetrics"
	"github.com/rudderlabs/rudder-server/services/rsources"
	transformerFeaturesService "github.com/rudderlabs/rudder-server/services/transformer"
	"github.com/rudderlabs/rudder-server/services/transientsource"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/pubsub"
	"github.com/rudderlabs/rudder-server/utils/tracing"
	. "github.com/rudderlabs/rudder-server/utils/tx" //nolint:staticcheck
	reportingtypes "github.com/rudderlabs/rudder-server/utils/types"
)

type mockObserver struct {
	calls []struct {
		source *backendconfig.SourceT
		events []types.TransformerEvent
	}
}

func (m *mockObserver) ObserveSourceEvents(source *backendconfig.SourceT, events []types.TransformerEvent) {
	m.calls = append(m.calls, struct {
		source *backendconfig.SourceT
		events []types.TransformerEvent
	}{source: source, events: events})
}

type mockTrackedUsersReporter struct {
	generateCalls []struct {
		jobs []*jobsdb.JobT
	}
	reportCalls []struct {
		reportedReports []*trackedusers.UsersReport
	}
}

func (m *mockTrackedUsersReporter) ReportUsers(_ context.Context, reports []*trackedusers.UsersReport, _ *Tx) error {
	m.reportCalls = append(m.reportCalls, struct {
		reportedReports []*trackedusers.UsersReport
	}{reportedReports: reports})
	return nil
}

func (m *mockTrackedUsersReporter) GenerateReportsFromJobs(jobs []*jobsdb.JobT, _ map[string]bool) []*trackedusers.UsersReport {
	m.generateCalls = append(m.generateCalls, struct {
		jobs []*jobsdb.JobT
	}{jobs: jobs})
	return lo.FilterMap(jobs, func(job *jobsdb.JobT, _ int) (*trackedusers.UsersReport, bool) {
		return &trackedusers.UsersReport{
			WorkspaceID: job.WorkspaceId,
			SourceID:    gjson.GetBytes(job.Parameters, "source_id").String(),
		}, true
	})
}

type testContext struct {
	mockCtrl                 *gomock.Controller
	mockBackendConfig        *mocksBackendConfig.MockBackendConfig
	mockGatewayJobsDB        *mocksJobsDB.MockJobsDB
	mockRouterJobsDB         *mocksJobsDB.MockJobsDB
	mockBatchRouterJobsDB    *mocksJobsDB.MockJobsDB
	mockEventSchemasDB       *mocksJobsDB.MockJobsDB
	mockArchivalDB           *mocksJobsDB.MockJobsDB
	MockReportingI           *mockreportingtypes.MockReporting
	MockDedup                *mockDedup.MockDedup
	MockObserver             *mockObserver
	MockRsourcesService      *rsources.MockJobService
	mockTrackedUsersReporter *mockTrackedUsersReporter
}

func (c *testContext) Setup(t testing.TB) {
	c.mockCtrl = gomock.NewController(t)
	c.mockBackendConfig = mocksBackendConfig.NewMockBackendConfig(c.mockCtrl)
	c.mockGatewayJobsDB = mocksJobsDB.NewMockJobsDB(c.mockCtrl)
	c.mockRouterJobsDB = mocksJobsDB.NewMockJobsDB(c.mockCtrl)
	c.mockBatchRouterJobsDB = mocksJobsDB.NewMockJobsDB(c.mockCtrl)
	c.mockEventSchemasDB = mocksJobsDB.NewMockJobsDB(c.mockCtrl)
	c.mockArchivalDB = mocksJobsDB.NewMockJobsDB(c.mockCtrl)
	c.MockRsourcesService = rsources.NewMockJobService(c.mockCtrl)

	c.mockBackendConfig.EXPECT().Subscribe(gomock.Any(), backendconfig.TopicProcessConfig).
		DoAndReturn(func(ctx context.Context, topic backendconfig.Topic) pubsub.DataChannel {
			ch := make(chan pubsub.DataEvent, 1)
			ch <- pubsub.DataEvent{
				Data: map[string]backendconfig.ConfigT{
					sampleWorkspaceID: sampleBackendConfig,
				},
				Topic: string(topic),
			}
			close(ch)
			return ch
		})
	c.MockReportingI = mockreportingtypes.NewMockReporting(c.mockCtrl)
	c.MockDedup = mockDedup.NewMockDedup(c.mockCtrl)
	c.MockObserver = &mockObserver{}
	c.mockTrackedUsersReporter = &mockTrackedUsersReporter{}
}

func (c *testContext) Finish() {
	c.mockCtrl.Finish()
}

func newTestContext(t testing.TB) *testContext {
	t.Helper()
	c := &testContext{}
	c.Setup(t)
	return c
}

// expectCrashRecovery expects the gateway jobsdb cleanup that Handle.Setup performs on startup.
func (c *testContext) expectCrashRecovery() *testContext {
	c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)
	return c
}

// prepareTestHandle configures proc with no isolation and sequential stores.
func prepareTestHandle(t testing.TB, proc *Handle) *Handle {
	t.Helper()
	isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
	require.NoError(t, err)
	proc.isolationStrategy = isolationStrategy
	proc.config.enableConcurrentStore = config.SingleValueLoader(false)
	return proc
}

const (
	WriteKeyEnabled           = "enabled-write-key"
	WriteKeyEnabledNoUT       = "enabled-write-key-no-ut"
	WriteKeyEnabledTp         = "enabled-write-key-tp"
	WriteKeyEnabledNoUT2      = "enabled-write-key-no-ut2"
	WriteKeyEnabledOnlyUT     = "enabled-write-key-only-ut"
	SourceIDEnabled           = "enabled-source"
	SourceIDEnabledName       = "SourceIDEnabled"
	SourceIDTransient         = "transient-source"
	SourceIDTransientName     = "SourceIDTransient"
	WriteKeyTransient         = "transient-write-key"
	SourceIDEnabledNoUT       = "enabled-source-no-ut"
	SourceIDEnabledNoUTName   = "SourceIDEnabledNoUT"
	SourceIDEnabledTp         = "enabled-source-tp"
	SourceIDEnabledTpName     = "SourceIDEnabledTp"
	WriteKeyHydrationTp       = "write-key-hydration-tp"
	SourceIDHydrationTp       = "source-hydration-tp"
	SourceIDHydrationTpName   = "SourceIDHydrationTp"
	SourceIDEnabledOnlyUT     = "enabled-source-only-ut"
	SourceIDEnabledOnlyUTName = "SourceIDEnabledOnlyUT"
	SourceIDEnabledNoUT2      = "enabled-source-no-ut2"
	SourceIDEnabledNoUT2Name  = "SourceIDEnabledNoUT2"
	SourceIDDisabled          = "disabled-source"
	SourceIDDisabledName      = "SourceIDDisabled"
	DestinationIDEnabledA     = "enabled-destination-a" // test destination router
	DestinationIDEnabledB     = "enabled-destination-b" // test destination batch router
	DestinationIDEnabledC     = "enabled-destination-c"
	DestinationIDDisabled     = "disabled-destination"

	SourceIDOneTrustConsent     = "source-id-oneTrust-consent"
	SourceIDOneTrustConsentName = "SourceIDOneTrustConsent"
	SourceIDGCM                 = "source-id-gcm"
	SourceIDGCMName             = "SourceIDGCM"
	WriteKeyOneTrustConsent     = "write-key-oneTrust-consent"
	WriteKeyGCM                 = "write-key-gcm"

	SourceIDKetchConsent     = "source-id-ketch-consent"
	SourceIDKetchConsentName = "SourceIDKetchConsent"
	WriteKeyKetchConsent     = "write-key-ketch-consent"
)

var (
	gatewayCustomVal = []string{"GW"}
	emptyJobsList    []*jobsdb.JobT

	sourceIDToName = map[string]string{
		SourceIDEnabled:         SourceIDEnabledName,
		SourceIDEnabledNoUT:     SourceIDEnabledNoUTName,
		SourceIDEnabledOnlyUT:   SourceIDEnabledOnlyUTName,
		SourceIDEnabledNoUT2:    SourceIDEnabledNoUT2Name,
		SourceIDDisabled:        SourceIDDisabledName,
		SourceIDOneTrustConsent: SourceIDOneTrustConsentName,
		SourceIDGCM:             SourceIDGCMName,
		SourceIDKetchConsent:    SourceIDKetchConsentName,
		SourceIDTransient:       SourceIDTransientName,
		SourceIDEnabledTp:       SourceIDEnabledTpName,
		SourceIDHydrationTp:     SourceIDHydrationTpName,
	}
)

// SetDisableDedupFeature overrides SetDisableDedupFeature configuration and returns previous value
func setDisableDedupFeature(proc *Handle, b bool) bool {
	prev := proc.config.enableDedup
	proc.config.enableDedup = b
	return prev
}

func setMainLoopTimeout(proc *Handle, timeout time.Duration) {
	proc.config.mainLoopTimeout = timeout
}

var (
	sampleWorkspaceID = "some-workspace-id"
	fblaSourceId      = "test-fbla-source-id"
	fblaSourceId2     = "test-fbla-source-id-2"
	fblaSourceId3     = "test-fbla-source-id-3"
	fblaSourceId4     = "test-fbla-source-id-4"
	fblaSourceId5     = "test-fbla-source-id-5"
)

// This configuration is assumed by all processor tests and, is returned on Subscribe of mocked backend config
var sampleBackendConfig = backendconfig.ConfigT{
	WorkspaceID: sampleWorkspaceID,
	Sources: []backendconfig.SourceT{
		{
			ID:       SourceIDDisabled,
			Name:     SourceIDDisabledName,
			WriteKey: WriteKeyEnabled,
			Enabled:  false,
		},
		{
			ID:       SourceIDEnabled,
			Name:     SourceIDEnabledName,
			WriteKey: WriteKeyEnabled,
			Enabled:  true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 DestinationIDEnabledB,
					Name:               "B",
					Enabled:            true,
					IsProcessorEnabled: true,
					Version:            1,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-b-definition-id",
						Name:        "MINIO",
						DisplayName: "enabled-destination-b-definition-display-name",
						Config:      map[string]any{},
					},
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "transformation-version-id",
						},
					},
				},
				{
					ID:                 DestinationIDEnabledC,
					Name:               "C",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-c-definition-id",
						Name:        "WEBHOOK",
						DisplayName: "enabled-destination-c-definition-display-name",
						Config:      map[string]any{"transformAtV1": "none"},
					},
				},
				// This destination should receive no events
				{
					ID:                 DestinationIDDisabled,
					Name:               "C",
					Enabled:            false,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-disabled",
						Name:        "destination-definition-name-disabled",
						DisplayName: "destination-definition-display-name-disabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:       SourceIDEnabledNoUT,
			Name:     SourceIDEnabledNoUTName,
			WriteKey: WriteKeyEnabledNoUT,
			Enabled:  true,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Category: "webhook",
			},
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
				},
				// This destination should receive no events
				{
					ID:                 DestinationIDDisabled,
					Name:               "C",
					Enabled:            false,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-disabled",
						Name:        "destination-definition-name-disabled",
						DisplayName: "destination-definition-display-name-disabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:       SourceIDEnabledOnlyUT,
			Name:     SourceIDEnabledOnlyUTName,
			WriteKey: WriteKeyEnabledOnlyUT,
			Enabled:  true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledB,
					Name:               "B",
					Enabled:            true,
					IsProcessorEnabled: true,
					Version:            1,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-b-definition-id",
						Name:        "MINIO",
						DisplayName: "enabled-destination-b-definition-display-name",
						Config:      map[string]any{},
					},
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "transformation-version-id",
						},
					},
				},
			},
		},
		{
			ID:       SourceIDEnabledNoUT2,
			Name:     SourceIDEnabledNoUT2Name,
			WriteKey: WriteKeyEnabledNoUT2,
			Enabled:  true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config: map[string]any{
							"supportedMessageTypes": []any{"identify", "track"},
						},
					},
				},
				// This destination should receive no events
				{
					ID:                 DestinationIDDisabled,
					Name:               "C",
					Enabled:            false,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-disabled",
						Name:        "destination-definition-name-disabled",
						DisplayName: "destination-definition-display-name-disabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:          SourceIDOneTrustConsent,
			Name:        SourceIDOneTrustConsentName,
			WriteKey:    WriteKeyOneTrustConsent,
			WorkspaceID: sampleWorkspaceID,
			Enabled:     true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 "dest-id-1",
					Name:               "D1",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"oneTrustCookieCategories": []any{
							map[string]any{"oneTrustCookieCategory": "category1"},
							map[string]any{"oneTrustCookieCategory": "category2"},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-2",
					Name:               "D2",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"oneTrustCookieCategories": []any{
							map[string]any{"oneTrustCookieCategory": ""},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-3",
					Name:               "D3",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"oneTrustCookieCategories": []any{
							map[string]any{"oneTrustCookieCategory": "category1"},
							map[string]any{"oneTrustCookieCategory": "someOtherCategory"},
							map[string]any{"oneTrustCookieCategory": "someOtherCategory2"},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-4",
					Name:               "D4",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"oneTrustCookieCategories": []any{
							map[string]any{"oneTrustCookieCategory": "category2"},
							map[string]any{"oneTrustCookieCategory": ""},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-5",
					Name:               "D5",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:          SourceIDGCM,
			Name:        SourceIDGCMName,
			WriteKey:    WriteKeyGCM,
			WorkspaceID: sampleWorkspaceID,
			Enabled:     true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 "gcm-dest-id-6",
					Name:               "D6",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider": "oneTrust",
								"consents": []map[string]any{
									{"consent": "consent category 2"},
									{"consent": "someOtherCategory"},
								},
							},
							map[string]any{
								"provider": "ketch",
								"consents": []map[string]any{
									{"consent": "purpose 4"},
									{"consent": "purpose 2"},
								},
							},
							map[string]any{
								"provider":           "custom",
								"resolutionStrategy": "or",
								"consents": []map[string]any{
									{"consent": "custom consent category 1"},
									{"consent": "custom consent category 2"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "gcm-dest-id-7",
					Name:               "D7",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"oneTrustCookieCategories": []any{
							map[string]any{"oneTrustCookieCategory": "consent category 1"},
						},
						"consentManagement": []any{
							map[string]any{
								"provider": "oneTrust",
								"consents": []map[string]any{
									{"consent": "consent category 1"},
									{"consent": "consent category 2"},
								},
							},
							map[string]any{
								"provider": "ketch",
								"consents": []map[string]any{
									{"consent": "purpose 1"},
									{"consent": "purpose 3"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "gcm-dest-id-8",
					Name:               "D8",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider": "oneTrust",
								"consents": []map[string]any{
									{"consent": "consent category 3"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-9",
					Name:               "D9",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider": "oneTrust",
								"consents": []map[string]any{},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "gcm-dest-id-10",
					Name:               "D10",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "gcm-dest-id-11",
					Name:               "D11",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider": "ketch",
								"consents": []map[string]any{
									{"consent": "purpose 1"},
									{"consent": "purpose 2"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "gcm-dest-id-12",
					Name:               "D12",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider":           "custom",
								"resolutionStrategy": "or",
								"consents": []map[string]any{
									{"consent": "consent category 2"},
									{"consent": "someOtherCategory"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-13",
					Name:               "D13",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider": "custom",
								"consents": []map[string]any{
									{"consent": "someOtherCategory"},
									{"consent": "consent category 4"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-14",
					Name:               "D14",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"consentManagement": []any{
							map[string]any{
								"provider":           "custom",
								"resolutionStrategy": "and",
								"consents": []map[string]any{
									{"consent": "custom consent category 3"},
									{"consent": "consent category 4"},
								},
							},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:          SourceIDKetchConsent,
			Name:        SourceIDKetchConsentName,
			WriteKey:    WriteKeyKetchConsent,
			WorkspaceID: sampleWorkspaceID,
			Enabled:     true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 "dest-id-5",
					Name:               "D5",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"ketchConsentPurposes": []any{
							map[string]any{"purpose": "purpose1"},
							map[string]any{"purpose": "purpose2"},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-6",
					Name:               "D6",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"ketchConsentPurposes": []any{
							map[string]any{"purpose": ""},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-7",
					Name:               "D7",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-8",
					Name:               "D8",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"ketchConsentPurposes": []any{
							map[string]any{"purpose": "purpose3"},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 "dest-id-9",
					Name:               "D9",
					Enabled:            true,
					IsProcessorEnabled: true,
					Config: map[string]any{
						"ketchConsentPurposes": []any{
							map[string]any{"purpose": "purpose1"},
							map[string]any{"purpose": "purpose3"},
						},
						"enableServerSideIdentify": false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-enabled",
						Name:        "destination-definition-name-enabled",
						DisplayName: "destination-definition-display-name-enabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:        SourceIDTransient,
			Name:      SourceIDTransientName,
			WriteKey:  WriteKeyTransient,
			Enabled:   true,
			Transient: true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
				},
				{
					ID:                 DestinationIDEnabledB,
					Name:               "B",
					Enabled:            true,
					IsProcessorEnabled: true,
					Version:            1,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-b-definition-id",
						Name:        "MINIO",
						DisplayName: "enabled-destination-b-definition-display-name",
						Config:      map[string]any{},
					},
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "transformation-version-id",
						},
					},
				},
				{
					ID:                 DestinationIDEnabledC,
					Name:               "C",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-c-definition-id",
						Name:        "WEBHOOK",
						DisplayName: "enabled-destination-c-definition-display-name",
						Config:      map[string]any{"transformAtV1": "none"},
					},
				},
				// This destination should receive no events
				{
					ID:                 DestinationIDDisabled,
					Name:               "C",
					Enabled:            false,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "destination-definition-disabled",
						Name:        "destination-definition-name-disabled",
						DisplayName: "destination-definition-display-name-disabled",
						Config:      map[string]any{},
					},
				},
			},
		},
		{
			ID:       SourceIDEnabledTp,
			Name:     SourceIDEnabledTpName,
			WriteKey: WriteKeyEnabledTp,
			Enabled:  true,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Category: "webhook",
			},
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
					// A tracking-plan source whose destination has a Transformation, so a
					// user_transformer row fires.
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "tp-transformation-version-id",
						},
					},
				},
			},
			DgSourceTrackingPlanConfig: backendconfig.DgSourceTrackingPlanConfigT{
				SourceId: SourceIDEnabledTp,
				TrackingPlan: backendconfig.TrackingPlanT{
					Id:      "tracking-plan-id",
					Version: 100,
				},
			},
		},
		{
			// Hydration-enabled and tracking-plan-enabled: a source that runs
			// hydration and tracking-plan validation ahead of the user transformer.
			ID:       SourceIDHydrationTp,
			Name:     SourceIDHydrationTpName,
			WriteKey: WriteKeyHydrationTp,
			Enabled:  true,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "hydration-tp-transformation-version-id",
						},
					},
				},
			},
			DgSourceTrackingPlanConfig: backendconfig.DgSourceTrackingPlanConfigT{
				SourceId: SourceIDHydrationTp,
				TrackingPlan: backendconfig.TrackingPlanT{
					Id:      "tracking-plan-id",
					Version: 100,
				},
			},
		},
		{
			// Hydration-enabled and tracking-plan-enabled: a source that runs
			// hydration and tracking-plan validation ahead of the user transformer.
			ID:       SourceIDHydrationTp,
			Name:     SourceIDHydrationTpName,
			WriteKey: WriteKeyHydrationTp,
			Enabled:  true,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			Destinations: []backendconfig.DestinationT{
				{
					ID:                 DestinationIDEnabledA,
					Name:               "A",
					Enabled:            true,
					IsProcessorEnabled: true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						ID:          "enabled-destination-a-definition-id",
						Name:        "enabled-destination-a-definition-name",
						DisplayName: "enabled-destination-a-definition-display-name",
						Config:      map[string]any{},
					},
					Transformations: []backendconfig.TransformationT{
						{
							VersionID: "hydration-tp-transformation-version-id",
						},
					},
				},
			},
			DgSourceTrackingPlanConfig: backendconfig.DgSourceTrackingPlanConfigT{
				SourceId: SourceIDHydrationTp,
				TrackingPlan: backendconfig.TrackingPlanT{
					Id:      "tracking-plan-id",
					Version: 100,
				},
			},
		},
		{
			ID:      fblaSourceId,
			Enabled: true,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Name:     "fbla",
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			WorkspaceID: "test-workspace-id",
		},
		{
			ID: fblaSourceId2,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Name:     "fbla",
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			WorkspaceID: "test-workspace-id",
		},
		{
			ID: fblaSourceId5,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Name:     "fbla",
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			WorkspaceID: "test-workspace-id",
		},
		{
			ID: fblaSourceId3,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Name:     "fbla",
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			WorkspaceID: "test-workspace-id",
		},
		{
			ID: fblaSourceId4,
			SourceDefinition: backendconfig.SourceDefinitionT{
				Name:     "fbla",
				Category: "webhook",
				Options: backendconfig.SourceDefinitionOptions{
					Hydration: struct {
						Enabled bool
					}{Enabled: true},
				},
			},
			WorkspaceID: "test-workspace-id",
		},
	},
	Settings: backendconfig.Settings{
		EventAuditEnabled: true,
	},
}

func initProcessor() {
	config.Reset()
	logger.Reset()
	admin.Init()
	misc.Init()
}

func TestTrackingPlanValidation(t *testing.T) {
	initProcessor()

	t.Run("RudderTyper", func(t *testing.T) {
		t.Run("Tracking plan id and version from DgSourceTrackingPlanConfig", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			mockTransformerClients := transformer.NewSimpleClients()
			mockTransformerClients.SetTrackingPlanValidateOutput(types.Response{})
			isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
			require.NoError(t, err)

			processor := NewHandle(config.Default, mockTransformerClients)
			processor.isolationStrategy = isolationStrategy
			processor.config.archivalEnabled = config.SingleValueLoader(false)
			processor.config.enableConcurrentStore = config.SingleValueLoader(false)
			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
			t.Log("Processor setup and init done")

			srcHydrationMsg, err := processor.preprocessStage(
				"",
				subJob{
					ctx: ctx,
					subJobs: []*jobsdb.JobT{
						{
							UUID:      uuid.New(),
							JobID:     1,
							CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
							ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
							CustomVal: gatewayCustomVal[0],
							EventPayload: createBatchPayload(
								WriteKeyEnabledTp,
								"2001-01-02T02:23:45.000Z",
								[]mockEventData{
									{
										id:                        "1",
										jobid:                     1,
										originalTimestamp:         "2000-01-02T01:23:45",
										expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
										sentAt:                    "2000-01-02 01:23",
										expectedSentAt:            "2000-01-02T01:23:00.000Z",
										expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
									},
								},
								func(e mockEventData) string {
									return fmt.Sprintf(`
										{
										  "rudderId": "some-rudder-id",
										  "messageId": "message-%[1]s",
										  "some-property": "property-%[1]s",
										  "originalTimestamp": %[2]q,
										  "sentAt": %[3]q
										}
									`,
										e.id,
										e.originalTimestamp,
										e.sentAt,
									)
								},
							),
							EventCount:    1,
							LastJobStatus: jobsdb.JobStatusT{},
							Parameters:    createBatchParameters(SourceIDEnabledTp),
							WorkspaceId:   sampleWorkspaceID,
						},
					},
				},
				0,
			)
			require.NoError(t, err)
			preTransMessage, err := processor.srcHydrationStage("", srcHydrationMsg)
			require.NoError(t, err)

			_, _ = processor.pretransformStage("", preTransMessage)

			require.Len(t, c.MockObserver.calls, 1)
			for _, v := range c.MockObserver.calls {
				for _, e := range v.events {
					require.EqualValues(t, "tracking-plan-id", e.Metadata.TrackingPlanID)
					require.EqualValues(t, 100, e.Metadata.TrackingPlanVersion) // from DgSourceTrackingPlanConfig
				}
			}
		})
		t.Run("Tracking plan version override from context.ruddertyper", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			mockTransformerClients := transformer.NewSimpleClients()
			mockTransformerClients.SetTrackingPlanValidateOutput(types.Response{})
			isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
			require.NoError(t, err)

			processor := NewHandle(config.Default, mockTransformerClients)
			processor.isolationStrategy = isolationStrategy
			processor.config.archivalEnabled = config.SingleValueLoader(false)
			processor.config.enableConcurrentStore = config.SingleValueLoader(false)
			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
			t.Log("Processor setup and init done")

			srcHydrationMsg, err := processor.preprocessStage(
				"",
				subJob{
					ctx: ctx,
					subJobs: []*jobsdb.JobT{
						{
							UUID:      uuid.New(),
							JobID:     1,
							CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
							ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
							CustomVal: gatewayCustomVal[0],
							EventPayload: createBatchPayload(
								WriteKeyEnabledTp,
								"2001-01-02T02:23:45.000Z",
								[]mockEventData{
									{
										id:                        "1",
										jobid:                     1,
										originalTimestamp:         "2000-01-02T01:23:45",
										expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
										sentAt:                    "2000-01-02 01:23",
										expectedSentAt:            "2000-01-02T01:23:00.000Z",
										expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
									},
								},
								func(e mockEventData) string {
									return fmt.Sprintf(`
										{
										  "rudderId": "some-rudder-id",
										  "messageId": "message-%[1]s",
										  "some-property": "property-%[1]s",
										  "originalTimestamp": %[2]q,
										  "sentAt": %[3]q,
										  "context": {
											"ruddertyper": {
                                              "trackingPlanId": "tracking-plan-id",
											  "trackingPlanVersion": 123
											}
										  }
										}
									`,
										e.id,
										e.originalTimestamp,
										e.sentAt,
									)
								},
							),
							EventCount:    1,
							LastJobStatus: jobsdb.JobStatusT{},
							Parameters:    createBatchParameters(SourceIDEnabledTp),
							WorkspaceId:   sampleWorkspaceID,
						},
					},
				},
				0,
			)
			require.NoError(t, err)
			preTransMessage, err := processor.srcHydrationStage("", srcHydrationMsg)
			require.NoError(t, err)
			_, _ = processor.pretransformStage("", preTransMessage)

			require.Len(t, c.MockObserver.calls, 1)
			for _, v := range c.MockObserver.calls {
				for _, e := range v.events {
					require.EqualValues(t, "tracking-plan-id", e.Metadata.TrackingPlanID)
					require.EqualValues(t, 123, e.Metadata.TrackingPlanVersion) // Overridden happens when tracking plan id is same in context.ruddertyper and DgSourceTrackingPlanConfig
				}
			}
		})
	})
}

func TestProcessorWithEventSchemasV2(t *testing.T) {
	initProcessor()

	prepareHandle := func(t *testing.T, c *testContext, proc *Handle) *Handle {
		proc.eventSchemaDB = c.mockEventSchemasDB
		proc.config.eventSchemaV2Enabled = true
		return prepareTestHandle(t, proc)
	}

	t.Run("event schemas DB", func(t *testing.T) {
		t.Run("should process events and write to event schemas DB", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			messages := map[string]mockEventData{
				// this message should be delivered only to destination A
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
				},
				// this message should not be delivered to destination A
				"message-2": {
					id:                        "2",
					jobid:                     1010,
					originalTimestamp:         "2000-02-02T01:23:45",
					expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": true, "enabled-destination-a-definition-display-name": false},
				},
				// this message should be delivered to all destinations
				"message-3": {
					id:                 "3",
					jobid:              2010,
					originalTimestamp:  "malformed timestamp",
					sentAt:             "2000-03-02T01:23:15",
					expectedSentAt:     "2000-03-02T01:23:15.000Z",
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": true},
				},
				// this message should be delivered to all destinations (default All value)
				"message-4": {
					id:                        "4",
					jobid:                     2010,
					originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
					expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{},
				},
				// this message should not be delivered to any destination
				"message-5": {
					id:                 "5",
					jobid:              2010,
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": false},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1002,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
					WorkspaceId:   sampleWorkspaceID,
				},
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						},
						createMessagePayloadWithoutSources,
					),
					EventCount:    2,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabledNoUT),
					WorkspaceId:   sampleWorkspaceID,
				},
				{
					UUID:          uuid.New(),
					JobID:         2002,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
					WorkspaceId:   sampleWorkspaceID,
				},
				{
					UUID:          uuid.New(),
					JobID:         2003,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
					WorkspaceId:   sampleWorkspaceID,
				},
				{
					UUID:      uuid.New(),
					JobID:     2010,
					CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2002-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-3"],
							messages["message-4"],
							messages["message-5"],
						},
						createMessagePayload,
					),
					EventCount:  3,
					Parameters:  createBatchParametersWithSources(SourceIDEnabledNoUT),
					WorkspaceId: sampleWorkspaceID,
				},
			}

			c.mockEventSchemasDB.EXPECT().
				WithStoreSafeTx(
					gomock.Any(),
					gomock.Any(),
				).Times(1).
				Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
					_ = f(jobsdb.EmptyStoreSafeTx())
				}).Return(nil)
			c.mockEventSchemasDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
				})

			c.mockArchivalDB.EXPECT().
				WithStoreSafeTx(
					gomock.Any(),
					gomock.Any(),
				).Times(1)
			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				Times(0)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareHandle(t, c, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
			t.Log("Processor setup and init done")
			srcHydrationMsg, err := processor.preprocessStage(
				"",
				subJob{
					ctx:     ctx,
					subJobs: unprocessedJobsList,
				},
				0,
			)
			require.NoError(t, err)
			preTransMessage, err := processor.srcHydrationStage("", srcHydrationMsg)
			require.NoError(t, err)
			_, _ = processor.pretransformStage("", preTransMessage)

			require.Len(t, c.MockObserver.calls, 1)
		})
	})
}

func TestArchival(t *testing.T) {
	initProcessor()

	t.Run("process events and write to archival DB", func(t *testing.T) {
		c := &testContext{}
		c.Setup(t)

		// crash recovery check
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

		defer c.Finish()

		prepareHandle := func(proc *Handle) *Handle {
			proc.archivalDB = c.mockArchivalDB
			proc.config.archivalEnabled = config.SingleValueLoader(true)
			proc.config.enableConcurrentStore = config.SingleValueLoader(false)
			isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
			require.NoError(t, err)
			proc.isolationStrategy = isolationStrategy
			return proc
		}

		messages := map[string]mockEventData{
			// this message should be delivered only to destination A
			"message-1": {
				id:                        "1",
				jobid:                     1010,
				originalTimestamp:         "2000-01-02T01:23:45",
				expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
				sentAt:                    "2000-01-02 01:23",
				expectedSentAt:            "2000-01-02T01:23:00.000Z",
				expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
				integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
			},
			// this message should not be delivered to destination A
			"message-2": {
				id:                        "2",
				jobid:                     1010,
				originalTimestamp:         "2000-02-02T01:23:45",
				expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
				expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
				integrations:              map[string]bool{"All": true, "enabled-destination-a-definition-display-name": false},
			},
			// this message should be delivered to all destinations
			"message-3": {
				id:                 "3",
				jobid:              2010,
				originalTimestamp:  "malformed timestamp",
				sentAt:             "2000-03-02T01:23:15",
				expectedSentAt:     "2000-03-02T01:23:15.000Z",
				expectedReceivedAt: "2002-01-02T02:23:45.000Z",
				integrations:       map[string]bool{"All": true},
			},
			// this message should be delivered to all destinations (default All value)
			"message-4": {
				id:                        "4",
				jobid:                     2010,
				originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
				expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
				expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
				integrations:              map[string]bool{},
			},
			// this message should not be delivered to any destination
			"message-5": {
				id:                 "5",
				jobid:              2010,
				expectedReceivedAt: "2002-01-02T02:23:45.000Z",
				integrations:       map[string]bool{"All": false},
			},
		}

		unprocessedJobsList := []*jobsdb.JobT{
			{
				UUID:          uuid.New(),
				JobID:         1002,
				CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:      uuid.New(),
				JobID:     1010,
				CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
				ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
				CustomVal: gatewayCustomVal[0],
				EventPayload: createBatchPayload(
					WriteKeyEnabledNoUT,
					"2001-01-02T02:23:45.000Z",
					[]mockEventData{
						messages["message-1"],
						messages["message-2"],
					},
					createMessagePayloadWithoutSources, // should be stored
				),
				EventCount:    2,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabledNoUT),
			},
			{
				UUID:          uuid.New(),
				JobID:         2002,
				CreatedAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:          uuid.New(),
				JobID:         2003,
				CreatedAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:      uuid.New(),
				JobID:     2010,
				CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
				ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
				CustomVal: gatewayCustomVal[0],
				EventPayload: createBatchPayload(
					WriteKeyEnabledNoUT,
					"2002-01-02T02:23:45.000Z",
					[]mockEventData{
						messages["message-3"],
						messages["message-4"],
						messages["message-5"],
					},
					createMessagePayload, // shouldn't be stored to archivedb
				),
				EventCount: 3,
				Parameters: createBatchParametersWithSources(SourceIDEnabledNoUT),
			},
		}

		c.mockArchivalDB.EXPECT().
			WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).
			Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)
		c.mockArchivalDB.EXPECT().
			StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
			Times(1).
			Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
				require.Len(t, jobs, 2)
			})

		mockTransformerClients := transformer.NewSimpleClients()
		processor := prepareHandle(NewHandle(config.Default, mockTransformerClients))

		Setup(processor, c, false, false, t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
		t.Log("Processor setup and init done")

		srcHydrationMsg, err := processor.preprocessStage(
			"",
			subJob{
				ctx:     ctx,
				subJobs: unprocessedJobsList,
			},
			0,
		)
		require.NoError(t, err)
		require.Nil(t, srcHydrationMsg.archivalJobs)
		preTransMessage, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		_, _ = processor.pretransformStage("", preTransMessage)

		require.Len(t, c.MockObserver.calls, 1)
	})

	t.Run("skip writing events belonging to transient sources in archival DB", func(t *testing.T) {
		c := &testContext{}
		c.Setup(t)

		// crash recovery check
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

		defer c.Finish()

		prepareHandle := func(proc *Handle) *Handle {
			proc.archivalDB = c.mockArchivalDB
			proc.config.archivalEnabled = config.SingleValueLoader(true)
			proc.config.enableConcurrentStore = config.SingleValueLoader(false)
			isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
			require.NoError(t, err)
			proc.isolationStrategy = isolationStrategy
			return proc
		}

		messages := map[string]mockEventData{
			// this message should be delivered only to destination A
			"message-1": {
				id:                        "1",
				jobid:                     1010,
				originalTimestamp:         "2000-01-02T01:23:45",
				expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
				sentAt:                    "2000-01-02 01:23",
				expectedSentAt:            "2000-01-02T01:23:00.000Z",
				expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
				integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
			},
			// this message should not be delivered to destination A
			"message-2": {
				id:                        "2",
				jobid:                     1010,
				originalTimestamp:         "2000-02-02T01:23:45",
				expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
				expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
				integrations:              map[string]bool{"All": true, "enabled-destination-a-definition-display-name": false},
			},
			// this message should be delivered to all destinations
			"message-3": {
				id:                 "3",
				jobid:              2010,
				originalTimestamp:  "malformed timestamp",
				sentAt:             "2000-03-02T01:23:15",
				expectedSentAt:     "2000-03-02T01:23:15.000Z",
				expectedReceivedAt: "2002-01-02T02:23:45.000Z",
				integrations:       map[string]bool{"All": true},
			},
			// this message should be delivered to all destinations (default All value)
			"message-4": {
				id:                        "4",
				jobid:                     2010,
				originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
				expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
				expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
				integrations:              map[string]bool{},
			},
			// this message should not be delivered to any destination
			"message-5": {
				id:                 "5",
				jobid:              2010,
				expectedReceivedAt: "2002-01-02T02:23:45.000Z",
				integrations:       map[string]bool{"All": false},
			},
		}

		unprocessedJobsList := []*jobsdb.JobT{
			{
				UUID:          uuid.New(),
				JobID:         1002,
				CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:      uuid.New(),
				JobID:     1010,
				CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
				ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
				CustomVal: gatewayCustomVal[0],
				EventPayload: createBatchPayload(
					WriteKeyTransient,
					"2001-01-02T02:23:45.000Z",
					[]mockEventData{
						messages["message-1"],
						messages["message-2"],
					},
					createMessagePayloadWithoutSources,
				),
				EventCount:    2,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDTransient),
			},
			{
				UUID:          uuid.New(),
				JobID:         2002,
				CreatedAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:          uuid.New(),
				JobID:         2003,
				CreatedAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
				ExpireAt:      time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
				CustomVal:     gatewayCustomVal[0],
				EventPayload:  nil,
				EventCount:    1,
				LastJobStatus: jobsdb.JobStatusT{},
				Parameters:    createBatchParameters(SourceIDEnabled),
			},
			{
				UUID:      uuid.New(),
				JobID:     2010,
				CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
				ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
				CustomVal: gatewayCustomVal[0],
				EventPayload: createBatchPayload(
					WriteKeyTransient,
					"2002-01-02T02:23:45.000Z",
					[]mockEventData{
						messages["message-3"],
						messages["message-4"],
						messages["message-5"],
					},
					createMessagePayload,
				),
				EventCount: 3,
				Parameters: createBatchParameters(SourceIDTransient),
			},
		}

		c.mockArchivalDB.EXPECT().
			WithStoreSafeTx(
				gomock.Any(),
				gomock.Any(),
			).Times(0)
		c.mockArchivalDB.EXPECT().
			StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
			Times(0)

		mockTransformerClients := transformer.NewSimpleClients()
		processor := prepareHandle(NewHandle(config.Default, mockTransformerClients))

		Setup(processor, c, false, false, t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
		t.Log("Processor setup and init done")

		srcHydrationMsg, err := processor.preprocessStage(
			"",
			subJob{
				ctx:     ctx,
				subJobs: unprocessedJobsList,
			},
			0,
		)
		require.NoError(t, err)
		require.Nil(t, srcHydrationMsg.archivalJobs)
		preTransMessage, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		_, _ = processor.pretransformStage("", preTransMessage)

		require.Len(t, c.MockObserver.calls, 1)
	})
}

func TestProcessorWithTrackedUsersFeatureEnabled(t *testing.T) {
	initProcessor()

	t.Run("trackedUsers", func(t *testing.T) {
		t.Run("should track Users from unprocessed jobs", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			messages := map[string]mockEventData{
				// this message should be delivered only to destination A
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
					params:                    map[string]string{"source_id": "enabled-source-no-ut"},
				},
				// this message should not be delivered to destination A
				"message-2": {
					id:                        "2",
					jobid:                     1010,
					originalTimestamp:         "2000-02-02T01:23:45",
					expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": true, "enabled-destination-a-definition-display-name": false},
					params:                    map[string]string{"source_id": "enabled-source-no-ut"},
				},
				// this message should be delivered to all destinations
				"message-3": {
					id:                 "3",
					jobid:              2010,
					originalTimestamp:  "malformed timestamp",
					sentAt:             "2000-03-02T01:23:15",
					expectedSentAt:     "2000-03-02T01:23:15.000Z",
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": true},
					params:             map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
				// this message should be delivered to all destinations (default All value)
				"message-4": {
					id:                        "4",
					jobid:                     2010,
					originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
					expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{},
					params:                    map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
				// this message should not be delivered to any destination
				"message-5": {
					id:                 "5",
					jobid:              2010,
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": false},
					params:             map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1002,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						}, createMessagePayloadWithoutSources,
					),
					EventCount:    2,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabledNoUT),
				},
				{
					UUID:          uuid.New(),
					JobID:         2002,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:          uuid.New(),
					JobID:         2003,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     2010,
					CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2002-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-3"],
							messages["message-4"],
							messages["message-5"],
						},
						createMessagePayloadWithoutSources,
					),
					EventCount: 3,
					Parameters: createBatchParametersWithSources(SourceIDEnabledNoUT),
				},
			}

			// The source for these jobs (SourceIDEnabledNoUT) is an event-stream (webhook)
			// source, not reverse-ETL. MAR only stamps/strips context.activation.fingerprint
			// on reverse-ETL sources, so here the strip is gated OFF: whatever a non-rETL event
			// carries under context.activation — including a value shaped like our metering
			// fingerprint — must reach the destination untouched. Inject into batch.0
			// (message-3) and batch.1 (message-4), the two messages routed to destination A, to
			// assert this across a multi-event batch.
			unprocessedJobsList[4].EventPayload, _ = sjson.SetBytes(
				unprocessedJobsList[4].EventPayload,
				"batch.0.context.activation",
				map[string]string{"fingerprint": "fp-1"},
			)
			unprocessedJobsList[4].EventPayload, _ = sjson.SetBytes(
				unprocessedJobsList[4].EventPayload,
				"batch.1.context.activation",
				map[string]string{"fingerprint": "fp-2", "custom": "keep-me"},
			)
			require.Greater(t, len(jsonparser.GetValueOrEmpty(unprocessedJobsList[4].EventPayload, "batch", "[0]", "context", "activation")), 0)
			require.Greater(t, len(jsonparser.GetValueOrEmpty(unprocessedJobsList[4].EventPayload, "batch", "[1]", "context", "activation")), 0)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))
			processor.trackedUsersReporter = c.mockTrackedUsersReporter
			processor.activationRecordsReporter = activationrecords.NewNoopActivationRecordsReporter()

			// Return a fixed response that matches our expectations for store calls.
			destinationTransformOutput := types.Response{
				Events: []types.TransformerResponse{
					{
						Output: map[string]any{
							"int-value":    0,
							"string-value": fmt.Sprintf("value-%s", DestinationIDEnabledA),
						},
						Metadata: types.Metadata{
							SourceID:      "source-from-transformer", // transformer should replay source id
							SourceName:    "source-from-transformer-name",
							DestinationID: "destination-from-transformer", // transformer should replay destination id
						},
					},
					{
						Output: map[string]any{
							"int-value":    1,
							"string-value": fmt.Sprintf("value-%s", DestinationIDEnabledA),
						},
						Metadata: types.Metadata{
							SourceID:      "source-from-transformer", // transformer should replay source id
							SourceName:    "source-from-transformer-name",
							DestinationID: "destination-from-transformer", // transformer should replay destination id
						},
					},
				},
			}
			// Capture the destination-bound transformer input so we can assert that
			// context.activation never reaches the destination.
			var capturedDestinationEvents []types.TransformerEvent
			mockTransformerClients.WithDynamicDestinationTransform(func(_ context.Context, events []types.TransformerEvent) types.Response {
				capturedDestinationEvents = append(capturedDestinationEvents, events...)
				return destinationTransformOutput
			})

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(
				gomock.Any(),
				jobsdb.GetQueryParams{
					CustomValFilters: gatewayCustomVal,
					JobsLimit:        processor.config.maxEventsToProcess.Load(),
					EventsLimit:      processor.config.maxEventsToProcess.Load(),
					PayloadSizeLimit: processor.payloadLimit.Load(),
				}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			assertStoreJob := func(job *jobsdb.JobT, i int, destination string) {
				assert.True(t, misc.IsValidUUID(job.UUID.String()))
				assert.Equal(t, int64(0), job.JobID)
				assert.WithinDuration(t, time.Now(), job.CreatedAt, 200*time.Millisecond)
				assert.WithinDuration(t, time.Now(), job.ExpireAt, 200*time.Millisecond)
				assert.Equal(t, fmt.Sprintf(`{"int-value":%d,"string-value":%q}`, i, destination), string(job.EventPayload))
				assert.Len(t, job.LastJobStatus.JobState, 0)
				assert.JSONEq(t, fmt.Sprintf(`{
					"source_id":"source-from-transformer",
					"source_name": "%s",
					"destination_id":"destination-from-transformer",
					"received_at":"",
					"transform_at":"processor",
					"message_id":"",
					"gateway_job_id":0,
					"source_task_run_id":"",
					"source_job_id":"",
					"source_job_run_id":"",
					"event_name":"",
					"event_type":"",
					"source_definition_id":"",
					"destination_definition_id":"",
					"source_category":"",
					"record_id":null,
					"workspaceId":"",
					"traceparent":"",
					"connection_id":"source-from-transformer:destination-from-transformer"
				}`, sourceIDToName[SourceIDEnabledNoUT]), string(job.Parameters))
			}
			// One Store call is expected for all events
			c.mockRouterJobsDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			callStoreRouter := c.mockRouterJobsDB.EXPECT().StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
					for i, job := range jobs {
						assertStoreJob(job, i, "value-enabled-destination-a")
					}
				})

			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut",
					},
					rsources.Stats{In: 2, Failed: 2},
				).Times(1).Return(nil)

			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut",
					},
					rsources.Stats{Out: 1},
				).Times(1).Return(nil)

			c.mockArchivalDB.EXPECT().
				WithStoreSafeTx(
					gomock.Any(),
					gomock.Any(),
				).Times(1).
				Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
					_ = f(jobsdb.EmptyStoreSafeTx())
				}).Return(nil)
			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
				})

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(unprocessedJobsList))).Times(1).After(callStoreRouter).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// jobs should be sorted by jobid, so order of statuses is different from order of jobs
					for i := range unprocessedJobsList {
						assertJobStatus(t, unprocessedJobsList[i], statuses[i], jobsdb.Succeeded.State)
					}
				})

			// jobs 1002, 2002 and 2003 carry no event payload, so they produce no events and
			// must not be handed to the tracked users reporter
			trackedUsersJobs := []*jobsdb.JobT{unprocessedJobsList[1], unprocessedJobsList[4]}
			trackerUsersReports := []*trackedusers.UsersReport{
				{
					SourceID: SourceIDEnabledNoUT,
				},
				{
					SourceID: SourceIDEnabledNoUT,
				},
			}
			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)
			processor.trackedUsersReporter = c.mockTrackedUsersReporter
			processor.activationRecordsReporter = activationrecords.NewNoopActivationRecordsReporter()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
			t.Log("Processor setup and init done")
			handlePendingGatewayJobs(t, processor)
			require.Len(t, c.mockTrackedUsersReporter.generateCalls, 1)
			require.Equal(t, trackedUsersJobs, c.mockTrackedUsersReporter.generateCalls[0].jobs)
			require.Len(t, c.mockTrackedUsersReporter.reportCalls, 1)
			require.Equal(t, trackerUsersReports, c.mockTrackedUsersReporter.reportCalls[0].reportedReports)
			// The strip is gated on source category: for this non-rETL (webhook) source
			// preprocessStage must NOT touch context.activation, so every destination-bound
			// event keeps exactly what it carried. The captured slice holds every event routed
			// to destination A (across the whole batch), not just the two we injected.
			require.NotEmpty(t, capturedDestinationEvents)
			seenInjectedMessages := map[string]bool{}
			for _, event := range capturedDestinationEvents {
				ctxMap, _ := event.Message["context"].(map[string]any)
				msgID, _ := event.Message["messageId"].(string)
				switch msgID {
				case "message-3":
					// non-rETL source: fingerprint-shaped value is preserved untouched
					require.Contains(t, ctxMap, "activation")
					require.Equal(t, map[string]any{"fingerprint": "fp-1"}, ctxMap["activation"])
				case "message-4":
					// non-rETL source: full context.activation preserved untouched
					require.Contains(t, ctxMap, "activation")
					require.Equal(t, map[string]any{"fingerprint": "fp-2", "custom": "keep-me"}, ctxMap["activation"])
				}
				if msgID != "" {
					seenInjectedMessages[msgID] = true
				}
			}
			// Both messages we injected context.activation into (batch.0/message-3 and
			// batch.1/message-4) must have reached the destination transformer (preserved).
			require.Contains(t, seenInjectedMessages, "message-3")
			require.Contains(t, seenInjectedMessages, "message-4")
		})
	})
}

// enabledDestinations returns the enabled destinations of sourceID whose definition is the
// fixture's "destination-definition-name-enabled", the input the consent filters operate on.
func enabledDestinations(proc *Handle, sourceID string) []backendconfig.DestinationT {
	proc.config.configSubscriberLock.RLock()
	defer proc.config.configSubscriberLock.RUnlock()
	var enabled []backendconfig.DestinationT
	for _, dest := range proc.config.sourceIdDestinationMap[sourceID] {
		if dest.Enabled && dest.DestinationDefinition.Name == "destination-definition-name-enabled" {
			enabled = append(enabled, dest)
		}
	}
	return enabled
}

// destinationAvailable reports whether at least one destination remains available for the event
// after integrations, consent and enabled-state filtering. A non-empty specificDestID narrows
// the check to that destination.
func destinationAvailable(proc *Handle, event types.SingularEventT, sourceID, specificDestID string) bool {
	available, _ := proc.classifyDestinations(event, proc.getSourceDestinations(sourceID), sourceID, specificDestID)
	return len(available) > 0
}

func TestProcessor(t *testing.T) {
	initProcessor()

	t.Run("Initialization", func(t *testing.T) {
		t.Run("should initialize (no jobs to recover)", func(t *testing.T) {
			c := newTestContext(t)
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			// crash recover returns empty list
			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			err := processor.Setup(
				t.Context(),
				c.mockBackendConfig,
				c.mockGatewayJobsDB,
				c.mockRouterJobsDB,
				c.mockBatchRouterJobsDB,
				nil,
				nil,
				nil,
				nil,
				transientsource.NewEmptyService(),
				fileuploader.NewDefaultProvider(),
				c.MockRsourcesService,
				transformerFeaturesService.NewNoOpService(),
				destinationdebugger.NewNoOpService(),
				transformationdebugger.NewNoOpService(),
				[]enricher.PipelineEnricher{},
				trackedusers.NewNoopDataCollector(),
				activationrecords.NewNoopActivationRecordsReporter(),
				rmetrics.NewPendingEventsRegistry(),
			)
			require.NoError(t, err)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
		})

		t.Run("should recover after crash", func(t *testing.T) {
			c := newTestContext(t)
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			err := processor.Setup(
				t.Context(),
				c.mockBackendConfig,
				c.mockGatewayJobsDB,
				c.mockRouterJobsDB,
				c.mockBatchRouterJobsDB,
				nil,
				nil,
				nil,
				nil,
				transientsource.NewEmptyService(),
				fileuploader.NewDefaultProvider(),
				c.MockRsourcesService,
				transformerFeaturesService.NewNoOpService(),
				destinationdebugger.NewNoOpService(),
				transformationdebugger.NewNoOpService(),
				[]enricher.PipelineEnricher{},
				trackedusers.NewNoopDataCollector(),
				activationrecords.NewNoopActivationRecordsReporter(),
				rmetrics.NewPendingEventsRegistry(),
			)
			require.NoError(t, err)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
		})
	})

	t.Run("normal operation", func(t *testing.T) {
		t.Run("should only send proper stats, if not pending jobs are returned", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			err := processor.Setup(
				t.Context(),
				c.mockBackendConfig,
				c.mockGatewayJobsDB,
				c.mockRouterJobsDB,
				c.mockBatchRouterJobsDB,
				nil,
				nil,
				nil,
				c.MockReportingI,
				transientsource.NewEmptyService(),
				fileuploader.NewDefaultProvider(),
				c.MockRsourcesService,
				transformerFeaturesService.NewNoOpService(),
				destinationdebugger.NewNoOpService(),
				transformationdebugger.NewNoOpService(),
				[]enricher.PipelineEnricher{},
				trackedusers.NewNoopDataCollector(),
				activationrecords.NewNoopActivationRecordsReporter(),
				rmetrics.NewPendingEventsRegistry(),
			)
			require.NoError(t, err)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(
				gomock.Any(),
				jobsdb.GetQueryParams{
					CustomValFilters: gatewayCustomVal,
					JobsLimit:        processor.config.maxEventsToProcess.Load(),
					EventsLimit:      processor.config.maxEventsToProcess.Load(),
					PayloadSizeLimit: processor.payloadLimit.Load(),
				}).Return(jobsdb.JobsResult{Jobs: emptyJobsList}, nil).Times(1)

			didWork := processor.handlePendingGatewayJobs("")
			require.False(t, didWork)
		})

		t.Run("should process unprocessed jobs to destination without user transformation", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			messages := map[string]mockEventData{
				// this message should be delivered only to destination A
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
					params:                    map[string]string{"source_id": "enabled-source-no-ut"},
				},
				// this message should not be delivered to destination A
				"message-2": {
					id:                        "2",
					jobid:                     1010,
					originalTimestamp:         "2000-02-02T01:23:45",
					expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": true, "enabled-destination-a-definition-display-name": false},
					params:                    map[string]string{"source_id": "enabled-source-no-ut"},
				},
				// this message should be delivered to all destinations
				"message-3": {
					id:                 "3",
					jobid:              2010,
					originalTimestamp:  "malformed timestamp",
					sentAt:             "2000-03-02T01:23:15",
					expectedSentAt:     "2000-03-02T01:23:15.000Z",
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": true},
					params:             map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
				// this message should be delivered to all destinations (default All value)
				"message-4": {
					id:                        "4",
					jobid:                     2010,
					originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
					expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{},
					params:                    map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
				// this message should not be delivered to any destination
				"message-5": {
					id:                 "5",
					jobid:              2010,
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": false},
					params:             map[string]string{"source_id": "enabled-source-no-ut", "source_job_run_id": "job_run_id_1", "source_task_run_id": "task_run_id_1"},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1002,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						}, createMessagePayloadWithoutSources,
					),
					EventCount:    2,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabledNoUT),
				},
				{
					UUID:          uuid.New(),
					JobID:         2002,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:          uuid.New(),
					JobID:         2003,
					CreatedAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     2010,
					CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledNoUT,
						"2002-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-3"],
							messages["message-4"],
							messages["message-5"],
						},
						createMessagePayloadWithoutSources,
					),
					EventCount: 3,
					Parameters: createBatchParametersWithSources(SourceIDEnabledNoUT),
				},
			}

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))
			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(
				gomock.Any(),
				jobsdb.GetQueryParams{
					CustomValFilters: gatewayCustomVal,
					JobsLimit:        processor.config.maxEventsToProcess.Load(),
					EventsLimit:      processor.config.maxEventsToProcess.Load(),
					PayloadSizeLimit: processor.payloadLimit.Load(),
				}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			mockTransformerClients.SetDestinationTransformOutput(
				types.Response{
					Events: []types.TransformerResponse{
						{
							Output: map[string]any{
								"int-value":    0,
								"string-value": fmt.Sprintf("value-%s", DestinationIDEnabledA),
							},
							Metadata: types.Metadata{
								SourceID:      "source-from-transformer", // transformer should replay source id
								SourceName:    "source-from-transformer-name",
								DestinationID: "destination-from-transformer", // transformer should replay destination id
							},
						},
						{
							Output: map[string]any{
								"int-value":    1,
								"string-value": fmt.Sprintf("value-%s", DestinationIDEnabledA),
							},
							Metadata: types.Metadata{
								SourceID:      "source-from-transformer", // transformer should replay source id
								SourceName:    "source-from-transformer-name",
								DestinationID: "destination-from-transformer", // transformer should replay destination id
							},
						},
					},
				},
			)

			assertStoreJob := func(job *jobsdb.JobT, i int, destination string) {
				assert.True(t, misc.IsValidUUID(job.UUID.String()))
				assert.Equal(t, int64(0), job.JobID)
				assert.WithinDuration(t, time.Now(), job.CreatedAt, 200*time.Millisecond)
				assert.WithinDuration(t, time.Now(), job.ExpireAt, 200*time.Millisecond)
				assert.Equal(t, fmt.Sprintf(`{"int-value":%d,"string-value":%q}`, i, destination), string(job.EventPayload))
				assert.Len(t, job.LastJobStatus.JobState, 0)
				assert.JSONEq(t, fmt.Sprintf(`{
					"source_id":"source-from-transformer",
					"source_name": "%s",
					"destination_id":"destination-from-transformer",
					"received_at":"",
					"transform_at":"processor",
					"message_id":"",
					"gateway_job_id":0,
					"source_task_run_id":"",
					"source_job_id":"",
					"source_job_run_id":"",
					"event_name":"",
					"event_type":"",
					"source_definition_id":"",
					"destination_definition_id":"",
					"source_category":"",
					"record_id":null,
					"workspaceId":"",
					"traceparent":"",
					"connection_id":"source-from-transformer:destination-from-transformer"
				}`, sourceIDToName[SourceIDEnabledNoUT]), string(job.Parameters))
			}
			// One Store call is expected for all events
			c.mockRouterJobsDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			callStoreRouter := c.mockRouterJobsDB.EXPECT().StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
					for i, job := range jobs {
						assertStoreJob(job, i, "value-enabled-destination-a")
					}
				})

			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut",
					},
					rsources.Stats{In: 2, Failed: 2},
				).Times(1).Return(nil)

			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut",
					},
					rsources.Stats{Out: 1},
				).Times(1).Return(nil)

			c.mockArchivalDB.EXPECT().
				WithStoreSafeTx(
					gomock.Any(),
					gomock.Any(),
				).Times(1).
				Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
					_ = f(jobsdb.EmptyStoreSafeTx())
				}).Return(nil)
			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
				})

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(unprocessedJobsList))).Times(1).After(callStoreRouter).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// jobs should be sorted by jobid, so order of statuses is different from order of jobs
					for i := range unprocessedJobsList {
						assertJobStatus(t, unprocessedJobsList[i], statuses[i], jobsdb.Succeeded.State)
					}
				})

			processorSetupAndAssertJobHandling(t, processor, c)
		})

		t.Run("should process unprocessed jobs to destination with only user transformation", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			messages := map[string]mockEventData{
				// this message should only be delivered to destination B
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-b-definition-display-name": true},
				},
				// this message should not be delivered to destination B
				"message-2": {
					id:                        "2",
					jobid:                     1010,
					originalTimestamp:         "2000-02-02T01:23:45",
					expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": true, "enabled-destination-b-definition-display-name": false},
				},
				// this message should be delivered to all destinations
				"message-3": {
					id:                 "3",
					jobid:              2010,
					originalTimestamp:  "malformed timestamp",
					sentAt:             "2000-03-02T01:23:15",
					expectedSentAt:     "2000-03-02T01:23:15.000Z",
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": true},
				},
				// this message should be delivered to all destinations (default All value)
				"message-4": {
					id:                        "4",
					jobid:                     2010,
					originalTimestamp:         "2000-04-02T02:23:15.000Z", // missing sentAt
					expectedOriginalTimestamp: "2000-04-02T02:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{},
				},
				// this message should not be delivered to any destination
				"message-5": {
					id:                 "5",
					jobid:              2010,
					expectedReceivedAt: "2002-01-02T02:23:45.000Z",
					integrations:       map[string]bool{"All": false},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1002,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 27, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  nil,
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledOnlyUT,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						},
						createMessagePayloadWithoutSources,
					),
					EventCount:    1,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabledOnlyUT),
				},
				{
					UUID:         uuid.New(),
					JobID:        2002,
					CreatedAt:    time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					ExpireAt:     time.Date(2020, 0o4, 28, 13, 27, 0o0, 0o0, time.UTC),
					CustomVal:    gatewayCustomVal[0],
					EventPayload: nil,
					EventCount:   1,
					Parameters:   createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:         uuid.New(),
					JobID:        2003,
					CreatedAt:    time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					ExpireAt:     time.Date(2020, 0o4, 28, 13, 28, 0o0, 0o0, time.UTC),
					CustomVal:    gatewayCustomVal[0],
					EventPayload: nil,
					EventCount:   1,
					Parameters:   createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     2010,
					CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabledOnlyUT,
						"2002-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-3"],
							messages["message-4"],
							messages["message-5"],
						},
						createMessagePayloadWithoutSources,
					),
					EventCount: 1,
					Parameters: createBatchParameters(SourceIDEnabledOnlyUT),
				},
			}

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), jobsdb.GetQueryParams{
				CustomValFilters: gatewayCustomVal,
				JobsLimit:        processor.config.maxEventsToProcess.Load(),
				EventsLimit:      processor.config.maxEventsToProcess.Load(),
				PayloadSizeLimit: processor.payloadLimit.Load(),
			}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			transformExpectations := map[string]transformExpectation{
				DestinationIDEnabledB: {
					events:                    3,
					messageIds:                "message-1,message-3,message-4",
					destinationDefinitionName: "minio",
				},
			}

			mockTransformerClients.WithDynamicUserTransform(func(ctx context.Context, clientEvents []types.TransformerEvent) types.Response {
				outputEvents := make([]types.TransformerResponse, 0)

				for _, event := range clientEvents {
					event.Message["user-transform"] = "value"
					outputEvents = append(outputEvents, types.TransformerResponse{
						Output: event.Message,
					})
				}

				return types.Response{
					Events: outputEvents,
				}
			})

			mockTransformerClients.WithDynamicDestinationTransform(func(ctx context.Context, clientEvents []types.TransformerEvent) types.Response {
				return assertDestinationTransform(t, messages, SourceIDEnabledOnlyUT, DestinationIDEnabledB, transformExpectations[DestinationIDEnabledB])(ctx, clientEvents, 1)
			})

			assertStoreJob := func(job *jobsdb.JobT, i int, destination string) {
				assert.True(t, misc.IsValidUUID(job.UUID.String()))
				assert.Equal(t, int64(0), job.JobID)
				assert.WithinDuration(t, time.Now(), job.CreatedAt, 200*time.Millisecond)
				assert.WithinDuration(t, time.Now(), job.ExpireAt, 200*time.Millisecond)
				// assert.Equal(t, "destination-definition-name-a", job.CustomVal)
				assert.Equal(t, fmt.Sprintf(`{"int-value":%d,"string-value":%q}`, i, destination), string(job.EventPayload))
				assert.Len(t, job.LastJobStatus.JobState, 0)
				assert.JSONEq(t, fmt.Sprintf(`{
					"source_id": "source-from-transformer",
					"source_name": "%s",
					"destination_id": "destination-from-transformer",
					"received_at": "",
					"transform_at": "processor",
					"message_id": "",
					"gateway_job_id": 0,
					"source_task_run_id": "",
					"source_job_id": "",
					"source_job_run_id": "",
					"event_name": "",
					"event_type": "",
					"source_definition_id": "",
					"destination_definition_id": "",
					"source_category": "",
					"record_id": null,
					"workspaceId": "",
					"traceparent": "",
					"connection_id":"source-from-transformer:destination-from-transformer"
				}`, sourceIDToName[SourceIDEnabledOnlyUT]), string(job.Parameters))
			}

			c.mockBatchRouterJobsDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)
			callStoreBatchRouter := c.mockBatchRouterJobsDB.EXPECT().StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).
				Do(func(ctx context.Context, tx jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
					assert.Len(t, jobs, 2)
					for i, job := range jobs {
						assertStoreJob(job, i, "value-enabled-destination-b")
					}
				})

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				AnyTimes()
			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(unprocessedJobsList))).Times(1).After(callStoreBatchRouter).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					for i := range unprocessedJobsList {
						assertJobStatus(t, unprocessedJobsList[i], statuses[i], jobsdb.Succeeded.State)
					}
				})

			processorSetupAndAssertJobHandling(t, processor, c)
		})

		t.Run("should process unprocessed jobs to destination without user transformation with enabled Dedup", func(t *testing.T) {
			c := newTestContext(t).expectCrashRecovery()
			messages := map[string]mockEventData{
				// this message should be delivered only to destination A
				"message-some-id-1": {
					id:                        "some-id",
					jobid:                     2010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-03-02T01:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-c-definition-display-name": true},
				},
				// this message should not be delivered to destination A
				"message-some-id-2": {
					id:                        "some-id",
					jobid:                     1010,
					originalTimestamp:         "2000-02-02T01:23:45",
					expectedOriginalTimestamp: "2000-02-02T01:23:45.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-c-definition-display-name": true},
				},
				"message-some-id-3": {
					id:                        "some-id",
					jobid:                     3010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-03-02T01:23:15.000Z",
					expectedReceivedAt:        "2002-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-c-definition-display-name": true},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabled,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-some-id-2"],
							messages["message-some-id-1"],
						},
						createMessagePayloadWithSameMessageId,
					),
					EventCount:    2,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
				{
					UUID:      uuid.New(),
					JobID:     2010,
					CreatedAt: time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 13, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabled,
						"2002-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-some-id-3"],
						},
						createMessagePayloadWithSameMessageId,
					),
					EventCount: 1,
					Parameters: createBatchParameters(SourceIDEnabled),
				},
			}

			mockTransformerClients := transformer.NewSimpleClients()
			callUnprocessed := c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), gomock.Any()).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)
			c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
				return map[dedup.BatchKey]bool{
					{Index: 0, Key: "message-some-id"}: true, // only first message with the same message id should be allowed
					// {Index: 1, Key: "message-some-id"}: false,
					// {Index: 2, Key: "message-some-id"}: false,
				}, nil
			}).After(callUnprocessed).AnyTimes()
			c.MockDedup.EXPECT().Commit(gomock.Any()).Times(1)

			// One Store call is expected for all events
			c.mockRouterJobsDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil).Times(1)
			callStoreRouter := c.mockRouterJobsDB.EXPECT().StoreInTx(gomock.Any(), gomock.Any(), gomock.Len(1)).Times(1)

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				AnyTimes()

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(unprocessedJobsList))).Times(1).After(callStoreRouter)
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, true, false, t)
			t.Cleanup(processor.Shutdown)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			t.Cleanup(processor.dedup.Close)
			processor.dedup = c.MockDedup
			c.MockDedup.EXPECT().Close().Times(1) // called by processor.Shutdown
			handlePendingGatewayJobs(t, processor)
		})
	})

	t.Run("transformations", func(t *testing.T) {
		t.Run("messages should be skipped on destination transform failures, without failing the job", func(t *testing.T) {
			c := newTestContext(t)
			messages := map[string]mockEventData{
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
				},
				"message-2": {
					id:                        "2",
					jobid:                     1011,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabled, "2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						},
						createMessagePayload,
					),
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
			}

			transformerResponses := []types.TransformerResponse{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					StatusCode: 400,
					Error:      "error-1",
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					StatusCode: 400,
					Error:      "error-2",
				},
			}

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), jobsdb.GetQueryParams{
				CustomValFilters: gatewayCustomVal,
				JobsLimit:        processor.config.maxEventsToProcess.Load(),
				EventsLimit:      processor.config.maxEventsToProcess.Load(),
				PayloadSizeLimit: processor.payloadLimit.Load(),
			}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)
			// Test transformer failure
			mockTransformerClients.SetDestinationTransformOutput(types.Response{
				Events:       []types.TransformerResponse{},
				FailedEvents: transformerResponses,
			})

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(unprocessedJobsList))).Times(1).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// job should be marked as successful regardless of transformer response
					assertJobStatus(t, unprocessedJobsList[0], statuses[0], jobsdb.Succeeded.State)
				})

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				AnyTimes()

			processorSetupAndAssertJobHandling(t, processor, c)
		})

		t.Run("messages should be skipped on user transform failures, without failing the job", func(t *testing.T) {
			c := newTestContext(t)
			messages := map[string]mockEventData{
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-b-definition-display-name": true},
				},
				"message-2": {
					id:                        "2",
					jobid:                     1011,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-b-definition-display-name": true},
				},
			}

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:      uuid.New(),
					JobID:     1010,
					CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal: gatewayCustomVal[0],
					EventPayload: createBatchPayload(
						WriteKeyEnabled,
						"2001-01-02T02:23:45.000Z",
						[]mockEventData{
							messages["message-1"],
							messages["message-2"],
						},
						createMessagePayload,
					),
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabled),
				},
			}

			transformerResponses := []types.TransformerResponse{
				{
					Metadata: types.Metadata{
						MessageIDs: []string{"message-1", "message-2"},
					},
					StatusCode: 400,
					Error:      "error-combined",
				},
			}

			var toRetryJobsList []*jobsdb.JobT

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), jobsdb.GetQueryParams{
				CustomValFilters: gatewayCustomVal,
				JobsLimit:        processor.config.maxEventsToProcess.Load(),
				EventsLimit:      processor.config.maxEventsToProcess.Load(),
				PayloadSizeLimit: processor.payloadLimit.Load(),
			}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			// Test transformer failure
			mockTransformerClients.SetUserTransformOutput(types.Response{
				Events:       []types.TransformerResponse{},
				FailedEvents: transformerResponses,
			})

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				AnyTimes()

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(toRetryJobsList)+len(unprocessedJobsList))).Times(1).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// job should be marked as successful regardless of transformer response
					assertJobStatus(t, unprocessedJobsList[0], statuses[0], jobsdb.Succeeded.State)
				})

			processorSetupAndAssertJobHandling(t, processor, c)
		})

		t.Run("should drop messages that the destination doesn't support", func(t *testing.T) {
			c := newTestContext(t)
			messages := map[string]mockEventData{
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
				},
			}
			payload := createBatchPayload(
				WriteKeyEnabledNoUT2,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{
					messages["message-1"],
				},
				createMessagePayload,
			)
			payload, _ = sjson.SetBytes(payload, "batch.0.type", "identify")

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1010,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  payload,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParameters(SourceIDEnabledNoUT2),
				},
			}

			var toRetryJobsList []*jobsdb.JobT

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), jobsdb.GetQueryParams{
				CustomValFilters: gatewayCustomVal,
				JobsLimit:        processor.config.maxEventsToProcess.Load(),
				EventsLimit:      processor.config.maxEventsToProcess.Load(),
				PayloadSizeLimit: processor.payloadLimit.Load(),
			}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(toRetryJobsList)+len(unprocessedJobsList))).Times(1).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// job should be marked as successful regardless of transformer response
					assertJobStatus(t, unprocessedJobsList[0], statuses[0], jobsdb.Succeeded.State)
				})

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				AnyTimes()

			processorSetupAndAssertJobHandling(t, processor, c)
		})

		t.Run("should drop messages where jobRunID is cancelled", func(t *testing.T) {
			c := newTestContext(t)
			messages := map[string]mockEventData{
				"message-1": {
					id:                        "1",
					jobid:                     1010,
					originalTimestamp:         "2000-01-02T01:23:45",
					expectedOriginalTimestamp: "2000-01-02T01:23:45.000Z",
					sentAt:                    "2000-01-02 01:23",
					expectedSentAt:            "2000-01-02T01:23:00.000Z",
					expectedReceivedAt:        "2001-01-02T02:23:45.000Z",
					integrations:              map[string]bool{"All": false, "enabled-destination-a-definition-display-name": true},
				},
			}
			payload := createBatchPayload(
				WriteKeyEnabledNoUT2,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{
					messages["message-1"],
				},
				createMessagePayload,
			)
			payload, _ = sjson.SetBytes(payload, "batch.0.type", "identify")

			unprocessedJobsList := []*jobsdb.JobT{
				{
					UUID:          uuid.New(),
					JobID:         1010,
					CreatedAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					ExpireAt:      time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
					CustomVal:     gatewayCustomVal[0],
					EventPayload:  payload,
					LastJobStatus: jobsdb.JobStatusT{},
					Parameters:    createBatchParametersWithSources(SourceIDEnabledNoUT2),
				},
			}

			var toRetryJobsList []*jobsdb.JobT

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), jobsdb.GetQueryParams{
				CustomValFilters: gatewayCustomVal,
				JobsLimit:        processor.config.maxEventsToProcess.Load(),
				EventsLimit:      processor.config.maxEventsToProcess.Load(),
				PayloadSizeLimit: processor.payloadLimit.Load(),
			}).Return(jobsdb.JobsResult{Jobs: unprocessedJobsList}, nil).Times(1)

			// Test transformer failure

			c.mockGatewayJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil).Times(1)
			c.mockGatewayJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Len(len(toRetryJobsList)+len(unprocessedJobsList))).Times(1).
				Do(func(ctx context.Context, txn jobsdb.UpdateSafeTx, statuses []*jobsdb.JobStatusT) {
					// job should be marked as successful regardless of transformer response
					assertJobStatus(t, unprocessedJobsList[0], statuses[0], jobsdb.Succeeded.State)
				})

			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut2",
					},
					rsources.Stats{Out: 1},
				).Times(1)
			c.MockRsourcesService.EXPECT().
				IncrementStats(
					gomock.Any(),
					gomock.Any(),
					"job_run_id_1",
					rsources.JobTargetKey{
						TaskRunID: "task_run_id_1",
						SourceID:  "enabled-source-no-ut2",
					},
					rsources.Stats{In: 1, Failed: 1},
				).Times(1)

			c.mockArchivalDB.EXPECT().WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)

			c.mockArchivalDB.EXPECT().
				StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
				Times(0)

			config.Set("drain.jobRunIDs", "job_run_id_1")
			defer config.Reset()
			processorSetupAndAssertJobHandling(t, processor, c)
		})
	})

	t.Run("MainLoop Tests", func(t *testing.T) {
		t.Run("Should not handle jobs when transformer features are not set", func(t *testing.T) {
			c := newTestContext(t)
			mockTransformerFeaturesService := mockFeatures.NewMockFeaturesService(c.mockCtrl)
			mockTransformerFeaturesService.EXPECT().Wait().Return(make(chan struct{})).AnyTimes()
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			// crash recover returns empty list
			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)
			err := processor.Setup(
				t.Context(),
				c.mockBackendConfig,
				c.mockGatewayJobsDB,
				c.mockRouterJobsDB,
				c.mockBatchRouterJobsDB,
				nil,
				nil,
				nil,
				nil,
				transientsource.NewEmptyService(),
				fileuploader.NewDefaultProvider(),
				c.MockRsourcesService,
				mockTransformerFeaturesService,
				destinationdebugger.NewNoOpService(),
				transformationdebugger.NewNoOpService(),
				[]enricher.PipelineEnricher{},
				trackedusers.NewNoopDataCollector(),
				activationrecords.NewNoopActivationRecordsReporter(),
				rmetrics.NewPendingEventsRegistry(),
			)
			require.NoError(t, err)
			t.Cleanup(processor.Shutdown)
			setMainLoopTimeout(processor, 1*time.Second)

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()

			c.mockBackendConfig.EXPECT().WaitForConfig(gomock.Any()).Times(1)
			c.mockRouterJobsDB.EXPECT().GetPileUpCounts(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
			c.mockBatchRouterJobsDB.EXPECT().GetPileUpCounts(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()

			var wg sync.WaitGroup
			wg.Go(func() {
				err := processor.Start(ctx)
				assert.NoError(t, err)
			})

			require.Never(t, func() bool {
				select {
				case <-processor.transformerFeaturesService.Wait():
					return true
				default:
					return false
				}
			}, 2*time.Second, 10*time.Millisecond)
			wg.Wait()
		})
	})

	t.Run("ProcessorLoop Tests", func(t *testing.T) {
		t.Run("Should not handle jobs when transformer features are not set", func(t *testing.T) {
			c := newTestContext(t)
			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			// crash recover returns empty list
			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)
			err := processor.Setup(
				t.Context(),
				c.mockBackendConfig,
				c.mockGatewayJobsDB,
				c.mockRouterJobsDB,
				c.mockBatchRouterJobsDB,
				nil,
				nil,
				nil,
				c.MockReportingI,
				transientsource.NewEmptyService(),
				fileuploader.NewDefaultProvider(),
				c.MockRsourcesService,
				transformerFeaturesService.NewNoOpService(),
				destinationdebugger.NewNoOpService(),
				transformationdebugger.NewNoOpService(),
				[]enricher.PipelineEnricher{},
				trackedusers.NewNoopDataCollector(),
				activationrecords.NewNoopActivationRecordsReporter(),
				rmetrics.NewPendingEventsRegistry(),
			)
			require.NoError(t, err)
			t.Cleanup(processor.Shutdown)

			processor.config.readLoopSleep = config.SingleValueLoader(time.Millisecond)

			c.mockBackendConfig.EXPECT().WaitForConfig(gomock.Any()).Times(1)
			c.mockRouterJobsDB.EXPECT().GetPileUpCounts(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
			c.mockBatchRouterJobsDB.EXPECT().GetPileUpCounts(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()

			c.mockGatewayJobsDB.EXPECT().GetUnprocessed(gomock.Any(), gomock.Any()).Times(0)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()

			require.NoError(t, processor.Start(ctx))
		})
	})

	t.Run("getConsentFilteredDestinations", func(t *testing.T) {
		t.Run("should filter based on oneTrust consent management preferences", func(t *testing.T) {
			c := newTestContext(t)
			eventWithDeniedConsents := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"deniedConsentIds": []any{"category1", "someOtherCategory"},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err1 := jsonrs.Marshal(eventWithDeniedConsents)
			require.NoError(t, err1)

			eventWithoutDeniedConsents := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"deniedConsentIds": []any{},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err2 := jsonrs.Marshal(eventWithoutDeniedConsents)
			require.NoError(t, err2)

			eventWithoutConsentManagementData := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context":           map[string]any{},
				"type":              "track",
				"channel":           "mobile",
				"rudderId":          "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId":         "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err3 := jsonrs.Marshal(eventWithoutConsentManagementData)
			require.NoError(t, err3)

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			require.True(t, destinationAvailable(processor, eventWithDeniedConsents, SourceIDOneTrustConsent, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithDeniedConsents,
				SourceIDOneTrustConsent,
				enabledDestinations(processor, SourceIDOneTrustConsent),
			), 3) // all except D1 and D3

			require.True(t, destinationAvailable(processor, eventWithoutDeniedConsents, SourceIDOneTrustConsent, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithoutDeniedConsents,
				SourceIDOneTrustConsent,
				enabledDestinations(processor, SourceIDOneTrustConsent),
			), 5) // all

			require.True(t, destinationAvailable(processor, eventWithoutConsentManagementData, SourceIDOneTrustConsent, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithoutConsentManagementData,
				SourceIDOneTrustConsent,
				enabledDestinations(processor, SourceIDOneTrustConsent),
			), 5) // all

			require.True(t, destinationAvailable(processor, eventWithoutConsentManagementData, SourceIDOneTrustConsent, "dest-id-1"))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithoutConsentManagementData,
				SourceIDOneTrustConsent,
				enabledDestinations(processor, SourceIDOneTrustConsent),
			), 5) // all
		})

		t.Run("should filter based on ketch consent management preferences", func(t *testing.T) {
			c := newTestContext(t)
			event := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"deniedConsentIds": []any{"purpose1", "purpose2", "someOtherCategory"},
					},
				},
				"type":      "track",
				"channel":   "android-srk",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"lbael":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err := jsonrs.Marshal(event)
			require.NoError(t, err)

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			filteredDestinations := processor.getConsentFilteredDestinations(
				event,
				SourceIDKetchConsent,
				enabledDestinations(processor, SourceIDKetchConsent),
			)
			require.Len(t, filteredDestinations, 4) // all except dest-id-5 since both purpose1 and purpose2 are denied
			require.True(t, destinationAvailable(processor, event, SourceIDKetchConsent, ""))
		})

		t.Run("should filter based on generic consent management preferences", func(t *testing.T) {
			c := newTestContext(t)
			eventWithoutConsentManagementData := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context":           map[string]any{},
				"type":              "track",
				"channel":           "mobile",
				"rudderId":          "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId":         "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err3 := jsonrs.Marshal(eventWithoutConsentManagementData)
			require.NoError(t, err3)

			eventWithDeniedConsentsGCM := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"provider":           "oneTrust",
						"resolutionStrategy": "and",
						"allowedConsentIds":  []any{"consent category 1"},
						"deniedConsentIds":   []any{"consent category 2", "someOtherCategory"},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err4 := jsonrs.Marshal(eventWithDeniedConsentsGCM)
			require.NoError(t, err4)

			eventWithoutDeniedConsentsGCM := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"provider":           "oneTrust",
						"resolutionStrategy": "and",
						"allowedConsentIds":  []any{"consent category 1", "consent category 2", "someOtherCategory", "consent category 3"},
						"deniedConsentIds":   []any{},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err5 := jsonrs.Marshal(eventWithoutDeniedConsentsGCM)
			require.NoError(t, err5)

			eventWithCustomConsentsGCM := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"provider":          "custom",
						"allowedConsentIds": []any{"consent category 1", "consent category 2"},
						"deniedConsentIds":  []any{"someOtherCategory", "consent category 3"},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err6 := jsonrs.Marshal(eventWithCustomConsentsGCM)
			require.NoError(t, err6)

			eventWithDeniedConsentsGCMKetch := types.SingularEventT{
				"originalTimestamp": "2019-03-10T10:10:10.10Z",
				"event":             "Demo Track",
				"sentAt":            "2019-03-10T10:10:10.10Z",
				"context": map[string]any{
					"consentManagement": map[string]any{
						"provider":           "ketch",
						"resolutionStrategy": "or",
						"allowedConsentIds":  []any{"consent category 2"},
						"deniedConsentIds":   []any{"purpose 1", "purpose 3"},
					},
				},
				"type":      "track",
				"channel":   "mobile",
				"rudderId":  "90ca6da0-292e-4e79-9880-f8009e0ae4a3",
				"messageId": "f9b9b8f0-c8e9-4f7b-b8e8-f8f8f8f8f8f8",
				"properties": map[string]any{
					"label":    "",
					"value":    float64(1),
					"testMap":  nil,
					"category": "",
					"floatVal": 4.51,
				},
				"integrations": map[string]any{
					"All": true,
				},
			}
			_, err7 := jsonrs.Marshal(eventWithDeniedConsentsGCMKetch)
			require.NoError(t, err7)

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, false, false, t)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			require.True(t, destinationAvailable(processor, eventWithoutConsentManagementData, SourceIDGCM, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithoutConsentManagementData,
				SourceIDGCM,
				enabledDestinations(processor, SourceIDGCM),
			), 9) // all

			require.True(t, destinationAvailable(processor, eventWithoutDeniedConsentsGCM, SourceIDGCM, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithoutDeniedConsentsGCM,
				SourceIDGCM,
				enabledDestinations(processor, SourceIDGCM),
			), 9) // all

			require.True(t, destinationAvailable(processor, eventWithCustomConsentsGCM, SourceIDGCM, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithCustomConsentsGCM,
				SourceIDGCM,
				enabledDestinations(processor, SourceIDGCM),
			), 8) // all except D13

			require.True(t, destinationAvailable(processor, eventWithDeniedConsentsGCM, SourceIDGCM, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithDeniedConsentsGCM,
				SourceIDGCM,
				enabledDestinations(processor, SourceIDGCM),
			), 7) // all except D6 and D7

			require.True(t, destinationAvailable(processor, eventWithDeniedConsentsGCMKetch, SourceIDGCM, ""))
			require.Len(t, processor.getConsentFilteredDestinations(
				eventWithDeniedConsentsGCMKetch,
				SourceIDGCM,
				enabledDestinations(processor, SourceIDGCM),
			), 8) // all except D7

			// some unknown destination ID is passed destination will be unavailable
			require.False(t, destinationAvailable(processor, eventWithDeniedConsentsGCMKetch, SourceIDGCM, "unknown-destination"))

			// known destination ID is passed and destination is enabled
			require.True(t, destinationAvailable(processor, eventWithDeniedConsentsGCMKetch, SourceIDTransient, DestinationIDEnabledA))

			// know destination ID is passed and destination is not enabled
			require.False(t, destinationAvailable(processor, eventWithDeniedConsentsGCMKetch, SourceIDTransient, DestinationIDDisabled))
		})
	})

	t.Run("getNonSuccessfulMetrics", func(t *testing.T) {
		t.Run("getNonSuccessfulMetrics", func(t *testing.T) {
			c := newTestContext(t)
			event1 := types.SingularEventT{
				"event":     "Demo Track1",
				"messageId": "msg1",
			}
			event2 := types.SingularEventT{
				"event":     "Demo Track2",
				"messageId": "msg2",
			}
			event3 := types.SingularEventT{
				"event":     "Demo Track3",
				"messageId": "msg3",
			}

			c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1)

			mockTransformerClients := transformer.NewSimpleClients()
			processor := prepareTestHandle(t, NewHandle(config.Default, mockTransformerClients))

			Setup(processor, c, false, true, t)
			t.Cleanup(processor.Shutdown)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

			commonMetadata := types.Metadata{SourceID: SourceIDEnabled, DestinationID: DestinationIDEnabledA}
			singularEventWithReceivedAt1 := types.SingularEventWithReceivedAt{
				SingularEvent: event1,
				ReceivedAt:    time.Now(),
			}
			singularEventWithReceivedAt2 := types.SingularEventWithReceivedAt{
				SingularEvent: event2,
				ReceivedAt:    time.Now(),
			}
			singularEventWithReceivedAt3 := types.SingularEventWithReceivedAt{
				SingularEvent: event3,
				ReceivedAt:    time.Now(),
			}
			eventsByMessageID := map[string]types.SingularEventWithReceivedAt{
				"msg1": singularEventWithReceivedAt1,
				"msg2": singularEventWithReceivedAt2,
				"msg3": singularEventWithReceivedAt3,
			}
			metadata1 := commonMetadata
			metadata1.MessageID = "msg1"
			metadata2 := commonMetadata
			metadata2.MessageID = "msg2"
			metadata3 := commonMetadata
			metadata3.MessageID = "msg3"

			inputEvents := []types.TransformerEvent{
				{Metadata: metadata1, Message: event1},
				{Metadata: metadata2, Message: event2},
				{Metadata: metadata3, Message: event3},
			}

			FailedEvents := []types.TransformerResponse{
				{StatusCode: 400, Metadata: metadata1, Output: event1},
				{StatusCode: 298, Metadata: metadata2, Output: event2},
				{StatusCode: 299, Metadata: metadata3, Output: event2},
			}

			transformerResponse := types.Response{
				Events:       []types.TransformerResponse{},
				FailedEvents: FailedEvents,
			}

			m := processor.getNonSuccessfulMetrics(transformerResponse,
				inputEvents,
				&commonMetadata,
				eventsByMessageID,
				reportingtypes.DEST_TRANSFORMER,
				responseStatusCode,
			)

			key := strings.Join([]string{
				commonMetadata.SourceID,
				commonMetadata.DestinationID,
				commonMetadata.SourceJobRunID,
				commonMetadata.EventName,
				commonMetadata.EventType,
			}, "!<<#>>!")

			require.Len(t, m.failedJobs, 2)
			require.Len(t, m.failedMetrics, 2)
			slices.SortFunc(m.failedMetrics, func(a, b *reportingtypes.PUReportedMetric) int {
				return a.StatusDetail.StatusCode - b.StatusDetail.StatusCode
			})
			require.Equal(t, 299, m.failedMetrics[0].StatusDetail.StatusCode)
			require.Equal(t, 400, m.failedMetrics[1].StatusDetail.StatusCode)
			require.Equal(t, 2, int(m.failedCountMap[key]))

			require.Len(t, m.filteredJobs, 1)
			require.Len(t, m.filteredMetrics, 1)
			require.Equal(t, 1, int(m.filteredCountMap[key]))
			require.Equal(t, 298, m.filteredMetrics[0].StatusDetail.StatusCode)
			require.Equal(t, jobsdb.Filtered.State, m.filteredMetrics[0].StatusDetail.Status)
		})
	})
}

func TestFilterByDestinationSupportedMessageTypes(t *testing.T) {
	destination := func(id string, config, definition map[string]any) backendconfig.DestinationT {
		return backendconfig.DestinationT{
			ID: id, Config: config, IsProcessorEnabled: true,
			DestinationDefinition: backendconfig.DestinationDefinitionT{Config: definition},
		}
	}
	event := func(dest backendconfig.DestinationT, messageType string) types.TransformerEvent {
		return types.TransformerEvent{
			Destination: dest, Message: map[string]any{"type": messageType},
			Metadata: types.Metadata{MessageID: dest.ID + ":" + messageType},
		}
	}
	drain := func(types.TransformerEvent) (bool, string) { return false, "" }

	t.Run("destination list without a definition list", func(t *testing.T) {
		trackOnly := destination("track-only", map[string]any{"supportedMessageTypes": []any{"track"}}, nil)
		unconfigured := destination("unconfigured", nil, nil)
		events := []types.TransformerEvent{
			event(trackOnly, " TRACK "), event(trackOnly, "page"), event(trackOnly, "identify"),
			event(unconfigured, "page"),
		}
		response := ConvertToFilteredTransformerResponse(events, true, drain)
		require.Len(t, response.Events, 2)
		require.Len(t, response.FailedEvents, 2)
		for _, failed := range response.FailedEvents {
			require.Equal(t, reportingtypes.FilterEventCode, failed.StatusCode)
			require.Equal(t, eventfilter.MessageTypeNotSupportedReason, failed.Error)
		}
	})

	t.Run("destination list only narrows the definition list", func(t *testing.T) {
		dest := destination("narrowed", map[string]any{"supportedMessageTypes": []any{"page", "track"}}, map[string]any{"supportedMessageTypes": []any{"track"}})
		response := ConvertToFilteredTransformerResponse([]types.TransformerEvent{event(dest, "page"), event(dest, "track")}, true, drain)
		require.Len(t, response.Events, 1)
		require.Equal(t, eventfilter.MessageTypeNotSupportedReason, response.FailedEvents[0].Error)
	})

	t.Run("empty list drops every type", func(t *testing.T) {
		dest := destination("empty", map[string]any{"supportedMessageTypes": []any{}}, nil)
		response := ConvertToFilteredTransformerResponse([]types.TransformerEvent{event(dest, "track")}, true, drain)
		require.Empty(t, response.Events)
		require.Equal(t, eventfilter.MessageTypeNotSupportedReason, response.FailedEvents[0].Error)
	})
}

func TestStaticFunctionTests(t *testing.T) {
	initProcessor()

	t.Run("TransformerFormatResponse Tests", func(t *testing.T) {
		t.Run("Should match ConvertToTransformerResponse without filtering", func(t *testing.T) {
			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"some-key-1": "some-value-1",
					},
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
					},
				},
			}
			expectedResponses := types.Response{
				Events: []types.TransformerResponse{
					{
						Output: map[string]any{
							"some-key-1": "some-value-1",
						},
						StatusCode: 200,
						Metadata: types.Metadata{
							MessageID: "message-1",
						},
					},
					{
						Output: map[string]any{
							"some-key-2": "some-value-2",
						},
						StatusCode: 200,
						Metadata: types.Metadata{
							MessageID: "message-2",
						},
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, false, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponses.Events[0].StatusCode, response.Events[0].StatusCode)
			require.Equal(t, expectedResponses.Events[0].Metadata.MessageID, response.Events[0].Metadata.MessageID)
			require.Equal(t, expectedResponses.Events[0].Output["some-key-1"], response.Events[0].Output["some-key-1"])
			require.Equal(t, expectedResponses.Events[1].StatusCode, response.Events[1].StatusCode)
			require.Equal(t, expectedResponses.Events[1].Metadata.MessageID, response.Events[1].Metadata.MessageID)
			require.Equal(t, expectedResponses.Events[1].Output["some-key-2"], response.Events[1].Output["some-key-2"])
		})
	})

	t.Run("getDiffMetrics Tests", func(t *testing.T) {
		t.Run("Should match diffMetrics response for Valid Inputs", func(t *testing.T) {
			// Case 1: Event name transformation (10 in -> 10 transformed)
			key1Input := strings.Join([]string{
				"source1", "dest1", "", "event1", "track",
			}, "!<<#>>!")
			key1Output := strings.Join([]string{
				"source1", "dest1", "", "updated_event1", "track",
			}, "!<<#>>!")

			// Case 2: Event splitting (10 in -> 10 original + 10 new)
			key2Input := strings.Join([]string{
				"source2", "dest2", "", "event2", "track",
			}, "!<<#>>!")
			key2NewEvent := strings.Join([]string{
				"source2", "dest2", "", "new_event2", "track",
			}, "!<<#>>!")

			// Case 3: Event with losses (10 in -> 7 success, 2 filtered, 1 dropped)
			key3 := strings.Join([]string{
				"source3", "dest3", "", "event3", "track",
			}, "!<<#>>!")

			inCountMetadataMap := map[string]MetricMetadata{
				key1Input: {
					sourceID:      "source1",
					destinationID: "dest1",
				},
				key2Input: {
					sourceID:      "source2",
					destinationID: "dest2",
				},
				key3: {
					sourceID:      "source3",
					destinationID: "dest3",
				},
			}

			successCountMetadataMap := map[string]MetricMetadata{
				key1Output: {
					sourceID:      "source1",
					destinationID: "dest1",
				},
				key2Input: {
					sourceID:      "source2",
					destinationID: "dest2",
				},
				key2NewEvent: {
					sourceID:      "source2",
					destinationID: "dest2",
				},
				key3: {
					sourceID:      "source3",
					destinationID: "dest3",
				},
			}

			inCountMap := map[string]int64{
				key1Input: 10, // Case 1: 10 input events
				key2Input: 10, // Case 2: 10 input events
				key3:      10, // Case 3: 10 input events
			}

			successCountMap := map[string]int64{
				key1Output:   10, // Case 1: 10 transformed events
				key2Input:    10, // Case 2: 10 original events
				key2NewEvent: 10, // Case 2: 10 new events
				key3:         7,  // Case 3: 7 successful events
			}

			failedCountMap := map[string]int64{
				key1Input: 0,
				key2Input: 0,
				key3:      1, // Case 3: 1 dropped event
			}

			filteredCountMap := map[string]int64{
				key1Input: 0,
				key2Input: 0,
				key3:      2, // Case 3: 2 filtered events
			}

			statsStore, err := memstats.New()
			require.NoError(t, err)
			response := getDiffMetrics(
				"outPU",
				inCountMetadataMap,
				successCountMetadataMap,
				inCountMap,
				successCountMap,
				failedCountMap,
				filteredCountMap,
				statsStore,
			)

			// Sort the response for consistent testing
			sort.Slice(response, func(i, j int) bool {
				if response[i].SourceID == response[j].SourceID {
					return response[i].StatusDetail.EventName < response[j].StatusDetail.EventName
				}
				return response[i].SourceID < response[j].SourceID
			})

			// Should include metrics for all cases
			require.Len(t, response, 3)

			// Case 1: Event name transformation
			diffMetric1Input := response[0]
			require.Equal(t, "source1", diffMetric1Input.SourceID)
			require.Equal(t, "event1", diffMetric1Input.StatusDetail.EventName)
			require.Equal(t, int64(-10), diffMetric1Input.StatusDetail.Count) // All input events transformed

			diffMetric1Output := response[1]
			require.Equal(t, "source1", diffMetric1Output.SourceID)
			require.Equal(t, "updated_event1", diffMetric1Output.StatusDetail.EventName)
			require.Equal(t, int64(10), diffMetric1Output.StatusDetail.Count) // All events transformed to new name

			// Case 2: Event splitting
			diffMetric2New := response[2]
			require.Equal(t, "source2", diffMetric2New.SourceID)
			require.Equal(t, "new_event2", diffMetric2New.StatusDetail.EventName)
			require.Equal(t, int64(10), diffMetric2New.StatusDetail.Count) // 10 new events added

			// Verify stats were recorded
			require.Equal(t, float64(0), statsStore.Get("processor_diff_count", stats.Tags{
				"stage":         "outPU",
				"sourceId":      "source1",
				"destinationId": "dest1",
			}).LastValue()) // Net change is 0 for transformation

			require.Equal(t, float64(10), statsStore.Get("processor_diff_count", stats.Tags{
				"stage":         "outPU",
				"sourceId":      "source2",
				"destinationId": "dest2",
			}).LastValue()) // Net addition of 10 new events
		})
	})

	t.Run("updateMetricMaps Tests", func(t *testing.T) {
		t.Run("Should update metric maps", func(t *testing.T) {
			proc := NewHandle(config.Default, nil)
			proc.reportingEnabled = true
			proc.reporting = &mockreportingtypes.MockReporting{}

			inputEvent := &types.TransformerResponse{
				Metadata: types.Metadata{
					SourceID:         "source-id-1",
					DestinationID:    "destination-id-1",
					TransformationID: "transformation-id-1",
					TrackingPlanID:   "tracking-plan-id-1",
					EventName:        "event-name-1",
					EventType:        "event-type-1",
				},
				StatusCode: 200,
				Error:      "",
				ValidationErrors: []types.ValidationError{
					{
						Type:    "type-1",
						Message: "message-1",
					},
					{
						Type:    "type-1",
						Message: "message-2",
					},
					{
						Type:    "type-2",
						Message: "message-1",
					},
				},
			}
			expectedMetricMetadata := MetricMetadata{
				sourceID:                inputEvent.Metadata.SourceID,
				destinationID:           inputEvent.Metadata.DestinationID,
				sourceJobRunID:          inputEvent.Metadata.SourceJobRunID,
				sourceJobID:             inputEvent.Metadata.SourceJobID,
				sourceTaskRunID:         inputEvent.Metadata.SourceTaskRunID,
				sourceDefinitionID:      inputEvent.Metadata.SourceDefinitionID,
				destinationDefinitionID: inputEvent.Metadata.DestinationDefinitionID,
				sourceCategory:          inputEvent.Metadata.SourceCategory,
				transformationID:        inputEvent.Metadata.TransformationID,
				transformationVersionID: inputEvent.Metadata.TransformationVersionID,
				trackingPlanID:          inputEvent.Metadata.TrackingPlanID,
				trackingPlanVersion:     inputEvent.Metadata.TrackingPlanVersion,
			}
			expectedConnectionDetails := &reportingtypes.ConnectionDetails{
				SourceID:                inputEvent.Metadata.SourceID,
				DestinationID:           inputEvent.Metadata.DestinationID,
				SourceJobRunID:          inputEvent.Metadata.SourceJobRunID,
				SourceJobID:             inputEvent.Metadata.SourceJobID,
				SourceTaskRunID:         inputEvent.Metadata.SourceTaskRunID,
				SourceDefinitionID:      inputEvent.Metadata.SourceDefinitionID,
				DestinationDefinitionID: inputEvent.Metadata.DestinationDefinitionID,
				SourceCategory:          inputEvent.Metadata.SourceCategory,
				TransformationID:        inputEvent.Metadata.TransformationID,
				TransformationVersionID: inputEvent.Metadata.TransformationVersionID,
				TrackingPlanID:          inputEvent.Metadata.TrackingPlanID,
				TrackingPlanVersion:     inputEvent.Metadata.TrackingPlanVersion,
			}
			connectionDetailsMap := make(map[string]*reportingtypes.ConnectionDetails)
			statusDetailsMap := make(map[string]map[string]*reportingtypes.StatusDetail)
			countMap := make(map[string]int64)
			countMetadataMap := make(map[string]MetricMetadata)
			// update metric maps
			proc.updateMetricMaps(countMetadataMap, countMap, connectionDetailsMap, statusDetailsMap, inputEvent, jobsdb.Succeeded.State, reportingtypes.TRACKINGPLAN_VALIDATOR, func() json.RawMessage { return nil }, nil)

			require.Len(t, countMetadataMap, 1)
			require.Len(t, countMap, 1)
			for k := range countMetadataMap {
				require.Equal(t, expectedMetricMetadata, countMetadataMap[k])
				require.Equal(t, int64(1), countMap[k])
			}

			require.Len(t, connectionDetailsMap, 1)
			require.Len(t, statusDetailsMap, 1)
			for k := range connectionDetailsMap {
				require.Equal(t, expectedConnectionDetails, connectionDetailsMap[k])
				require.Len(t, statusDetailsMap[k], 3) // count of distinct error types: "type-1", "type-2", ""
			}
		})
	})

	t.Run("ConvertToTransformerResponse Tests", func(t *testing.T) {
		t.Run("Should filter out unsupported message types", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"identify"},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"some-key-1": "some-value-1",
						"type":       "  IDENTIFY ",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       "track",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       123,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[1].Message,
						StatusCode: 298,
						Metadata:   events[1].Metadata,
						Error:      "Message type not supported",
					},
					{
						Output:     events[2].Message,
						StatusCode: 400,
						Metadata:   events[2].Metadata,
						Error:      "Invalid message type. Type assertion failed",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(_ types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("Should filter out identify events when it is supported but serverSideIdentify is disabled", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				ID: "some-destination-id",
				Config: map[string]any{
					"enableServerSideIdentify": false,
				},
				IsProcessorEnabled: true, // assuming the mode is cloud/hybrid
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"identify", "track"},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"some-key-1": "some-value-1",
						"type":       "  IDENTIFY ",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       "track",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       123,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 298,
						Metadata:   events[0].Metadata,
						Error:      "Message type not supported",
					},
					{
						Output:     events[2].Message,
						StatusCode: 400,
						Metadata:   events[2].Metadata,
						Error:      "Invalid message type. Type assertion failed",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("Should allow all events when no supportedMessageTypes key is present in config", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"some-key-1": "some-value-1",
						"type":       "  IDENTIFY ",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       "track",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       123,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
					{
						Output:     events[2].Message,
						StatusCode: 200,
						Metadata:   events[2].Metadata,
					},
				},
				FailedEvents: nil,
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})
		t.Run("Should allow all events when supportedMessageTypes is not an array", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": "identify",
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"some-key-1": "some-value-1",
						"type":       "  IDENTIFY ",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       "track",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"some-key-2": "some-value-2",
						"type":       123,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
					{
						Output:     events[2].Message,
						StatusCode: 200,
						Metadata:   events[2].Metadata,
					},
				},
				FailedEvents: nil,
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("Should filter out messages containing unsupported events", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": "Credit Card Removed"},
					},
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"type":  "track",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 298,
						Metadata:   events[0].Metadata,
						Error:      "Event not supported",
					},
					{
						Output:     events[2].Message,
						StatusCode: 400,
						Metadata:   events[2].Metadata,
						Error:      "Invalid message event. Type assertion failed",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("Shouldn;t filter out messages if listOfConversions config is corrupted", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID: "message-1",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID: "message-2",
					},
					Message: map[string]any{
						"type":  "track",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
					{
						Output:     events[2].Message,
						StatusCode: 200,
						Metadata:   events[2].Metadata,
					},
				},
				FailedEvents: nil,
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("When web sourceType is sending events to cloud-mode destination, should filter out any event types that are not track/group", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "cloud",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "page"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
						"hybridModeCloudEventsFilter": map[string]any{
							"web": map[string]any{
								"messageType": []any{"track", "group"},
							},
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "identify",
						"event": "User Authenticated",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[1].Message,
						StatusCode: 298,
						Metadata:   events[1].Metadata,
						Error:      "Message type not supported",
					},
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("When web sourceType is sending events to device-mode destination, should filter out all the events to this destination", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: false,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "device",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "alias"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
						"hybridModeCloudEventsFilter": map[string]any{
							"web": map[string]any{
								"messageType": []any{"track", "group"},
							},
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: nil,
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 298,
						Metadata:   events[0].Metadata,
						Error:      "Filtering event based on hybridModeFilter",
					},
					{
						Output:     events[1].Message,
						StatusCode: 298,
						Metadata:   events[1].Metadata,
						Error:      "Filtering event based on hybridModeFilter",
					},
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("When web sourceType is sending events to hybrid-mode destination, should filter out any event types that are not track/group", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "hybrid",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "alias"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
						"hybridModeCloudEventsFilter": map[string]any{
							"web": map[string]any{
								"messageType": []any{"track", "group"},
							},
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("When web sourceType is sending events to hybrid-mode destination & hybridModeCloudEventsFilter is not present, should filter out all the events with event.type not in supportedMessageTypes to this destination", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "hybrid",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "alias"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "group",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		t.Run("When web sourceType is sending events to hybrid-mode destination & hybridModeCloudEventsFilter.web is a string, should filter out all the events with event.type not in supportedMessageTypes to this destination", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "hybrid",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "alias"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
						"hybridModeCloudEventsFilter": map[string]any{
							"web": "al",
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "group",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "web",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})

		// source-type(in sourceDefinition) is empty string
		t.Run("When web sourceType is sending events to hybrid-mode destination & hybridModeCloudEventsFilter.web.messageType supports track only but sourceType is coming up as empty string, should filter out all the events with event.type not in supportedMessageTypes", func(t *testing.T) {
			destinationConfig := backendconfig.DestinationT{
				IsProcessorEnabled: true,
				Config: map[string]any{
					"enableServerSideIdentify": false,
					"listOfConversions": []any{
						map[string]any{"conversions": "Credit Card Added"},
						map[string]any{"conversions": 1},
					},
					"connectionMode": "hybrid",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"supportedMessageTypes": []any{"track", "group", "alias"},
						"supportedConnectionModes": map[string]any{
							"android": []any{
								"cloud",
								"device",
							},
							"web": []any{
								"cloud",
								"device",
								"hybrid",
							},
						},
						"hybridModeCloudEventsFilter": map[string]any{
							"web": map[string]any{
								"messageType": []any{"track"},
							},
						},
					},
				},
			}

			events := []types.TransformerEvent{
				{
					Metadata: types.Metadata{
						MessageID:            "message-1",
						SourceDefinitionType: "",
					},
					Message: map[string]any{
						"type":  "track",
						"event": "Cart Cleared",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "",
					},
					Message: map[string]any{
						"type":  "group",
						"event": "Credit Card Added",
					},
					Destination: destinationConfig,
				},
				{
					Metadata: types.Metadata{
						MessageID:            "message-2",
						SourceDefinitionType: "",
					},
					Message: map[string]any{
						"type":  "screen",
						"event": 2,
					},
					Destination: destinationConfig,
				},
			}
			expectedResponse := types.Response{
				Events: []types.TransformerResponse{
					{
						Output:     events[0].Message,
						StatusCode: 200,
						Metadata:   events[0].Metadata,
					},
					{
						Output:     events[1].Message,
						StatusCode: 200,
						Metadata:   events[1].Metadata,
					},
				},
				FailedEvents: []types.TransformerResponse{
					{
						Output:     events[2].Message,
						StatusCode: 298,
						Metadata:   events[2].Metadata,
						Error:      "Message type not supported",
					},
				},
			}
			response := ConvertToFilteredTransformerResponse(events, true, func(event types.TransformerEvent) (bool, string) { return false, "" })
			require.Equal(t, expectedResponse, response)
		})
	})
}

type mockEventData struct {
	id                        string
	jobid                     int64
	originalTimestamp         string
	expectedOriginalTimestamp string
	sentAt                    string
	expectedSentAt            string
	expectedReceivedAt        string
	integrations              map[string]bool
	params                    map[string]string
}

type transformExpectation struct {
	events                    int
	messageIds                string
	receiveMetadata           bool
	destinationDefinitionName string
}

func createMessagePayload(e mockEventData) string {
	integrationsBytes, _ := jsonrs.Marshal(e.integrations)
	return fmt.Sprintf(
		`{"rudderId":"some-rudder-id","messageId":"message-%s","integrations":%s,"some-property":"property-%s",`+
			`"originalTimestamp":%q,"sentAt":%q,"recordId":{"id":"record_id_1"},"context":{"sources":`+
			`{"task_run_id":"task_run_id_1","batch_id":"batch_id_1","job_run_id":"job_run_id_1",`+
			`"task_id":"task_id_1","job_id":"job_id_1"}}}`,
		e.id, integrationsBytes, e.id, e.originalTimestamp, e.sentAt,
	)
}

func createMessagePayloadWithoutSources(e mockEventData) string {
	integrationsBytes, _ := jsonrs.Marshal(e.integrations)
	return fmt.Sprintf(
		`{"rudderId":"some-rudder-id","messageId":"message-%s","integrations":%s,"some-property":"property-%s",`+
			`"originalTimestamp":%q,"sentAt":%q,"context":{}}`,
		e.id, integrationsBytes, e.id, e.originalTimestamp, e.sentAt,
	)
}

func createMessagePayloadWithSameMessageId(e mockEventData) string {
	integrationsBytes, _ := jsonrs.Marshal(e.integrations)
	return fmt.Sprintf(
		`{"rudderId":"some-rudder-id","messageId":"message-%s","integrations":%s,"some-property":"property-%s",`+
			`"originalTimestamp":%q,"sentAt":%q}`, "some-id", integrationsBytes, e.id, e.originalTimestamp, e.sentAt,
	)
}

func createBatchPayload(writeKey, receivedAt string, events []mockEventData, eventCreator func(mockEventData) string) []byte {
	payloads := make([]string, 0)
	for _, event := range events {
		payloads = append(payloads, eventCreator(event))
	}
	batch := strings.Join(payloads, ",")
	return fmt.Appendf(nil,
		`{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":%q}`, writeKey, batch, receivedAt,
	)
}

func createBatchParameters(sourceId string) []byte {
	return fmt.Appendf(nil, `{"source_id":%q}`, sourceId)
}

func createBatchParametersWithSources(sourceId string) []byte {
	return fmt.Appendf(nil, `{"source_id":%q,"source_job_run_id":"job_run_id_1","source_task_run_id":"task_run_id_1"}`, sourceId)
}

// assertJobStatus uses assert because it runs inside mock callbacks invoked from processor goroutines.
func assertJobStatus(t assert.TestingT, job *jobsdb.JobT, status *jobsdb.JobStatusT, expectedState string) {
	assert.Equal(t, job.JobID, status.JobID)
	assert.Equal(t, expectedState, status.JobState)
	assert.WithinDuration(t, time.Now(), status.RetryTime, 200*time.Millisecond)
	assert.WithinDuration(t, time.Now(), status.ExecTime, 200*time.Millisecond)
}

// assertDestinationTransform returns a destination transform mock that asserts on its input.
// It uses assert because the processor invokes destination transforms from its own goroutines.
func assertDestinationTransform(
	t assert.TestingT,
	messages map[string]mockEventData,
	sourceId, destinationID string, // nolint: unparam
	expectations transformExpectation,
) func(
	ctx context.Context,
	clientEvents []types.TransformerEvent,
	batchSize int,
) types.Response {
	return func(
		ctx context.Context,
		clientEvents []types.TransformerEvent,
		batchSize int,
	) types.Response {
		assert.Len(t, clientEvents, expectations.events)

		messageIDs := make([]string, 0)
		for i := range clientEvents {
			event := clientEvents[i]
			messageID := event.Message["messageId"].(string)
			messageIDs = append(messageIDs, messageID)
			// Expect all messages belong to same destination
			assert.Equal(t, destinationID, event.Destination.ID)
			// Expect metadata
			assert.Equal(t, destinationID, event.Metadata.DestinationID)
			// Metadata are stripped from destination transform, if a user transform occurred before.
			if expectations.receiveMetadata {
				assert.Equal(t, fmt.Sprintf("%s-definition-name", destinationID), event.Metadata.DestinationType)
				assert.Equal(t, messages[messageID].jobid, event.Metadata.JobID)
				assert.Equal(t, messageID, event.Metadata.MessageID)
				assert.Equal(t, sourceId, event.Metadata.SourceID)
				assert.Equal(t, sourceIDToName[sourceId], event.Metadata.SourceName)
				rawEvent, err := jsonrs.Marshal(event)
				assert.NoError(t, err)
				recordID := gjson.GetBytes(rawEvent, "message.recordId").Value()
				if recordID == nil {
					assert.Nil(t, event.Metadata.RecordID)
				} else {
					assert.Equal(t, recordID, event.Metadata.RecordID)
				}
				jobRunID := messages[messageID].params["source_job_run_id"]
				assert.Equal(t, jobRunID, event.Metadata.SourceJobRunID)
				taskRunID := messages[messageID].params["source_task_run_id"]
				assert.Equal(t, taskRunID, event.Metadata.SourceTaskRunID)
				sourcesJobID := gjson.GetBytes(rawEvent, "message.context.sources.job_id").String()
				assert.Equal(t, sourcesJobID, event.Metadata.SourceJobID)
			} else {
				assert.EqualValues(t, 0, event.Metadata.JobID)
				assert.Equal(t, "", event.Metadata.MessageID)
				assert.Equal(t, sourceId, event.Metadata.SourceID)
				assert.Equal(t, sourceIDToName[sourceId], event.Metadata.SourceName)
			}

			// Expect timestamp fields
			expectTimestamp := func(input string, expected time.Time) {
				inputTime, _ := time.Parse(misc.RFC3339Milli, input)
				assertTimeCirca(t, expected, inputTime, time.Second)
			}

			parseTimestamp := func(timestamp string, defaultTimeStamp time.Time) time.Time {
				parsed, ok := time.Parse(misc.RFC3339Milli, timestamp)
				if ok != nil {
					return defaultTimeStamp
				} else {
					return parsed
				}
			}

			receivedAt := parseTimestamp(messages[messageID].expectedReceivedAt, time.Now())
			sentAt := parseTimestamp(messages[messageID].expectedSentAt, receivedAt)
			originalTimestamp := parseTimestamp(messages[messageID].expectedOriginalTimestamp, receivedAt)

			expectTimestamp(event.Message["receivedAt"].(string), receivedAt)
			expectTimestamp(event.Message["sentAt"].(string), sentAt)
			expectTimestamp(event.Message["originalTimestamp"].(string), originalTimestamp)
			expectTimestamp(event.Message["timestamp"].(string), misc.GetChronologicalTimeStamp(receivedAt, sentAt, originalTimestamp))

			// Expect message properties
			assert.Equal(t, fmt.Sprintf("property-%s", messages[messageID].id), event.Message["some-property"].(string))

			if destinationID == "enabled-destination-b" {
				assert.Equal(t, "value", event.Message["user-transform"].(string))
			}
		}

		assert.Equal(t, expectations.messageIds, strings.Join(messageIDs, ","))

		return types.Response{
			Events: []types.TransformerResponse{
				{
					Output: map[string]any{
						"int-value":    0,
						"string-value": fmt.Sprintf("value-%s", destinationID),
					},
					Metadata: types.Metadata{
						SourceID:      "source-from-transformer", // transformer should replay source id
						SourceName:    "source-from-transformer-name",
						DestinationID: "destination-from-transformer", // transformer should replay destination id
					},
				},
				{
					Output: map[string]any{
						"int-value":    1,
						"string-value": fmt.Sprintf("value-%s", destinationID),
					},
					Metadata: types.Metadata{
						SourceID:      "source-from-transformer", // transformer should replay source id
						SourceName:    "source-from-transformer-name",
						DestinationID: "destination-from-transformer", // transformer should replay destination id
					},
				},
			},
		}
	}
}

func processorSetupAndAssertJobHandling(t testing.TB, processor *Handle, c *testContext) {
	t.Helper()
	Setup(processor, c, false, false, t)
	t.Cleanup(processor.Shutdown)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, processor.config.asyncInit.WaitContext(ctx))
	t.Log("Processor setup and init done")
	handlePendingGatewayJobs(t, processor)
}

func Setup(processor *Handle, c *testContext, enableDedup, enableReporting bool, t testing.TB) {
	t.Helper()
	setDisableDedupFeature(processor, enableDedup)
	err := processor.Setup(
		t.Context(),
		c.mockBackendConfig,
		c.mockGatewayJobsDB,
		c.mockRouterJobsDB,
		c.mockBatchRouterJobsDB,
		c.mockEventSchemasDB,
		c.mockArchivalDB,
		nil,
		c.MockReportingI,
		transientsource.NewStaticService([]string{SourceIDTransient}),
		fileuploader.NewDefaultProvider(),
		c.MockRsourcesService,
		transformerFeaturesService.NewNoOpService(),
		destinationdebugger.NewNoOpService(),
		transformationdebugger.NewNoOpService(),
		[]enricher.PipelineEnricher{},
		trackedusers.NewNoopDataCollector(),
		activationrecords.NewNoopActivationRecordsReporter(),
		rmetrics.NewPendingEventsRegistry(),
	)
	require.NoError(t, err)
	processor.reportingEnabled = enableReporting
	processor.sourceObservers = []sourceObserver{c.MockObserver}
	processor.tracer = tracing.New(stats.NOPTracer)
}

func handlePendingGatewayJobs(t testing.TB, processor *Handle) {
	t.Helper()
	didWork := processor.handlePendingGatewayJobs("")
	require.True(t, didWork)
}

func TestJobSplitter(t *testing.T) {
	inputJobs := func() []*jobsdb.JobT {
		return []*jobsdb.JobT{
			{JobID: 1}, {JobID: 2}, {JobID: 3}, {JobID: 4}, {JobID: 5},
		}
	}
	t.Run("default subJobSize: 2k", func(t *testing.T) {
		proc := NewHandle(config.Default, nil)
		expectedSubJobs := []subJob{
			{
				ctx: context.Background(),
				subJobs: []*jobsdb.JobT{
					{JobID: 1}, {JobID: 2}, {JobID: 3}, {JobID: 4}, {JobID: 5},
				},
				hasMore: false,
			},
		}
		require.Equal(t, expectedSubJobs, proc.jobSplitter(context.Background(), inputJobs(), nil))
	})
	t.Run("subJobSize: 1, i.e. dividing read jobs into batch of 1", func(t *testing.T) {
		proc := NewHandle(config.Default, nil)
		proc.config.subJobSize = 1
		expectedSubJobs := []subJob{
			{
				ctx:     context.Background(),
				subJobs: []*jobsdb.JobT{{JobID: 1}},
				hasMore: true,
			},
			{
				ctx:     context.Background(),
				subJobs: []*jobsdb.JobT{{JobID: 2}},
				hasMore: true,
			},
			{
				ctx:     context.Background(),
				subJobs: []*jobsdb.JobT{{JobID: 3}},
				hasMore: true,
			},
			{
				ctx:     context.Background(),
				subJobs: []*jobsdb.JobT{{JobID: 4}},
				hasMore: true,
			},
			{
				ctx:     context.Background(),
				subJobs: []*jobsdb.JobT{{JobID: 5}},
				hasMore: false,
			},
		}
		require.Equal(t, expectedSubJobs, proc.jobSplitter(context.Background(), inputJobs(), nil))
	})
	t.Run("subJobSize: 2, i.e. dividing read jobs into batch of 2", func(t *testing.T) {
		proc := NewHandle(config.Default, nil)
		proc.config.subJobSize = 2
		expectedSubJobs := []subJob{
			{
				ctx: context.Background(),
				subJobs: []*jobsdb.JobT{
					{JobID: 1},
					{JobID: 2},
				},
				hasMore: true,
			},
			{
				ctx: context.Background(),
				subJobs: []*jobsdb.JobT{
					{JobID: 3},
					{JobID: 4},
				},
				hasMore: true,
			},
			{
				ctx: context.Background(),
				subJobs: []*jobsdb.JobT{
					{JobID: 5},
				},
				hasMore: false,
			},
		}
		require.Equal(t, expectedSubJobs, proc.jobSplitter(context.Background(), inputJobs(), nil))
	})
}

func TestConfigFilter(t *testing.T) {
	t.Run("testing config filter", func(t *testing.T) {
		t.Run("success-full test", func(t *testing.T) {
			intgConfig := backendconfig.DestinationT{
				ID:   "1",
				Name: "test",
				Config: map[string]any{
					"config_key":   "config_value",
					"long_config1": "long_config1_value..................................",
					"long_config2": map[string]any{"hello": "world"},
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"configFilters": []any{"long_config1", "long_config2"},
					},
				},
				Enabled:            true,
				IsProcessorEnabled: true,
			}
			expectedEvent := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: backendconfig.DestinationT{
					ID:   "1",
					Name: "test",
					Config: map[string]any{
						"config_key": "config_value",
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						Config: map[string]any{
							"configFilters": []any{"long_config1", "long_config2"},
						},
					},
					Enabled:            true,
					IsProcessorEnabled: true,
				},
			}
			event := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: intgConfig,
			}
			filterConfig(&event)
			require.Equal(t, expectedEvent, event)
		})

		t.Run("success-full test with marshalling", func(t *testing.T) {
			var intgConfig backendconfig.DestinationT
			var destDef backendconfig.DestinationDefinitionT
			intgConfigStr := `{
				"id": "1",
				"name": "test",
				"config": {
					"config_key":"config_value",
					"long_config1": "long_config1_value..................................",
					"long_config2": {"hello": "world"}
				},
				"enabled": true,
				"isProcessorEnabled": true
			}`
			destDefStr := `{
				"config": {
					"configFilters": ["long_config1", "long_config2"]
				}
			}`
			require.NoError(t, jsonrs.Unmarshal([]byte(intgConfigStr), &intgConfig))
			require.NoError(t, jsonrs.Unmarshal([]byte(destDefStr), &destDef))
			intgConfig.DestinationDefinition = destDef
			expectedEvent := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: backendconfig.DestinationT{
					ID:   "1",
					Name: "test",
					Config: map[string]any{
						"config_key": "config_value",
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						Config: map[string]any{
							"configFilters": []any{"long_config1", "long_config2"},
						},
					},
					Enabled:            true,
					IsProcessorEnabled: true,
				},
			}
			event := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: intgConfig,
			}
			filterConfig(&event)
			require.Equal(t, expectedEvent, event)
		})

		t.Run("failure test", func(t *testing.T) {
			intgConfig := backendconfig.DestinationT{
				ID:   "1",
				Name: "test",
				Config: map[string]any{
					"config_key":   "config_value",
					"long_config1": "long_config1_value..................................",
					"long_config2": map[string]any{"hello": "world"},
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Config: map[string]any{
						"configFilters": nil,
					},
				},
				Enabled:            true,
				IsProcessorEnabled: true,
			}
			expectedEvent := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: backendconfig.DestinationT{
					ID:   "1",
					Name: "test",
					Config: map[string]any{
						"config_key":   "config_value",
						"long_config1": "long_config1_value..................................",
						"long_config2": map[string]any{"hello": "world"},
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						Config: map[string]any{
							"configFilters": nil,
						},
					},
					Enabled:            true,
					IsProcessorEnabled: true,
				},
			}
			event := types.TransformerEvent{
				Message: types.SingularEventT{
					"MessageID": "messageId-1",
				},
				Destination: intgConfig,
			}
			filterConfig(&event)
			require.Equal(t, expectedEvent, event)
		})
	})
}

func Test_GetTimestampFromEvent(t *testing.T) {
	input := []struct {
		event             types.TransformerEvent
		timestamp         time.Time
		expectedTimeStamp time.Time
	}{
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{
					"timestamp": "2021-06-09T09:00:00.000Z",
				},
			},
			timestamp:         time.Now(),
			expectedTimeStamp: time.Date(2021, 6, 9, 9, 0, 0, 0, time.UTC),
		},
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{},
			},
			timestamp:         time.Now(),
			expectedTimeStamp: time.Now(),
		},
	}

	for _, in := range input {
		t.Run("GetTimestampFromEvent", func(t *testing.T) {
			got := getTimestampFromEvent(in.event.Message, "timestamp", in.timestamp)
			require.WithinDuration(t, in.expectedTimeStamp, got, 200*time.Millisecond, "expected timestamp %v, got %v", in.expectedTimeStamp, got)
		})
	}
}

func Test_EnhanceWithTimeFields(t *testing.T) {
	input := []struct {
		event                     types.TransformerEvent
		singularEvent             types.SingularEventT
		recievedAt                time.Time
		expectedSentAt            string
		expectedTimeStamp         string
		expectedOriginalTimestamp string
	}{
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{
					"timestamp": "2021-06-09T09:00:00.000Z",
				},
			},
			singularEvent: types.SingularEventT{
				"originalTimestamp": "2021-06-09T09:00:00.000Z",
				"sentAt":            "2021-06-09T09:00:00.000Z",
			},
			recievedAt:                time.Date(2021, 6, 9, 9, 0, 0, 0, time.UTC),
			expectedSentAt:            "2021-06-09T09:00:00.000Z",
			expectedTimeStamp:         "2021-06-09T09:00:00.000Z",
			expectedOriginalTimestamp: "2021-06-09T09:00:00.000Z",
		},
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{
					"timestamp": "2021-06-09T09:00:00.000Z",
				},
			},
			singularEvent:             types.SingularEventT{},
			recievedAt:                time.Date(2021, 6, 9, 9, 0, 0, 0, time.UTC),
			expectedSentAt:            "2021-06-09T09:00:00.000Z",
			expectedTimeStamp:         "2021-06-09T09:00:00.000Z",
			expectedOriginalTimestamp: "2021-06-09T09:00:00.000Z",
		},
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{},
			},
			singularEvent:             types.SingularEventT{},
			recievedAt:                time.Date(2021, 6, 9, 9, 0, 0, 0, time.UTC),
			expectedSentAt:            "2021-06-09T09:00:00.000Z",
			expectedTimeStamp:         "2021-06-09T09:00:00.000Z",
			expectedOriginalTimestamp: "2021-06-09T09:00:00.000Z",
		},
		{
			event: types.TransformerEvent{
				Message: types.SingularEventT{},
			},
			singularEvent: types.SingularEventT{
				"originalTimestamp": "2021-06-09T09:30:00.000Z",
				"sentAt":            "2021-06-09T09:15:00.000Z",
			},
			recievedAt:                time.Date(2021, 6, 9, 9, 45, 0, 0, time.UTC),
			expectedSentAt:            "2021-06-09T09:15:00.000Z",
			expectedTimeStamp:         "2021-06-09T10:00:00.000Z", // timestamp = receivedAt - (sentAt - originalTimestamp)
			expectedOriginalTimestamp: "2021-06-09T09:30:00.000Z",
		},
	}

	for _, in := range input {
		t.Run("EnhanceWithTimeFields", func(t *testing.T) {
			enhanceWithTimeFields(&in.event, in.singularEvent, in.recievedAt, 0)
			require.Equal(t, in.expectedSentAt, in.event.Message["sentAt"])
			require.Equal(t, in.expectedTimeStamp, in.event.Message["timestamp"])
			require.Equal(t, in.expectedOriginalTimestamp, in.event.Message["originalTimestamp"])
		})
	}
}

func TestProcessorClockSkewTolerance(t *testing.T) {
	initProcessor()
	processor, conf, _, _ := newVisibilityProcessor(t, false)
	t.Cleanup(processor.Shutdown)

	job := &jobsdb.JobT{
		JobID:       1,
		UUID:        uuid.New(),
		WorkspaceId: sampleWorkspaceID,
		Parameters:  createBatchParameters(SourceIDEnabled),
		EventCount:  2,
		EventPayload: fmt.Appendf(nil, `{"writeKey":%q,"receivedAt":"2021-06-09T09:00:10.000Z","batch":[
			{"rudderId":"user","messageId":"no gap","type":"track","originalTimestamp":"2021-06-09T10:00:00.000+01:00","sentAt":"2021-06-09T09:00:10.000Z"},
			{"rudderId":"user","messageId":"small gap","type":"track","originalTimestamp":"2021-06-09T10:00:00.000+01:00","sentAt":"2021-06-09T09:00:09.000Z"}
		]}`, WriteKeyEnabled),
	}
	timestamps := func(t *testing.T) map[string]any {
		msg, err := processor.preprocessStage("", subJob{ctx: t.Context(), subJobs: []*jobsdb.JobT{job}}, 0)
		require.NoError(t, err)
		got := make(map[string]any)
		for _, event := range msg.groupedEventsBySourceId[SourceIDT(SourceIDEnabled)] {
			got[event.Metadata.MessageID] = event.Message["timestamp"]
		}
		return got
	}

	require.Equal(t, map[string]any{"no gap": "2021-06-09T09:00:00.000Z", "small gap": "2021-06-09T09:00:01.000Z"}, timestamps(t), "off by default")
	conf.Set("Processor.clockSkewTolerance", "2s")
	require.Equal(t, map[string]any{"no gap": "2021-06-09T09:00:00.000Z", "small gap": "2021-06-09T09:00:00.000Z"}, timestamps(t), "applied without a restart")
}

func Test_EnhanceWithTimeFields_ClockSkewTolerance(t *testing.T) {
	const (
		originalTimestamp = "2021-06-09T09:00:00.000Z"
		sentAt            = "2021-06-09T09:00:10.000Z"
	)
	sent := time.Date(2021, 6, 9, 9, 0, 10, 0, time.UTC)

	testCases := []struct {
		name              string
		tolerance         time.Duration
		receivedAt        time.Time
		singularEvent     types.SingularEventT
		messageTimestamp  string
		expectedTimestamp string
	}{
		{
			name:              "disabled, the gap is added to the original timestamp",
			receivedAt:        sent.Add(time.Second),
			expectedTimestamp: "2021-06-09T09:00:01.000Z",
		},
		{
			name:              "received after sentAt, within the tolerance",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(time.Minute),
			expectedTimestamp: originalTimestamp,
		},
		{
			name:              "received after sentAt, beyond the tolerance",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(time.Minute + time.Millisecond),
			expectedTimestamp: "2021-06-09T09:01:00.001Z",
		},
		{
			name:              "received before sentAt, within the tolerance",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(-time.Minute),
			expectedTimestamp: originalTimestamp,
		},
		{
			name:              "received before sentAt, beyond the tolerance",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(-time.Minute - time.Millisecond),
			expectedTimestamp: "2021-06-09T08:58:59.999Z",
		},
		{
			name:              "no sentAt",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(time.Hour),
			singularEvent:     types.SingularEventT{"originalTimestamp": originalTimestamp},
			expectedTimestamp: originalTimestamp,
		},
		{
			name:              "no originalTimestamp",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(time.Second),
			singularEvent:     types.SingularEventT{"sentAt": sentAt},
			expectedTimestamp: "2021-06-09T09:00:11.000Z",
		},
		{
			name:              "a timestamp set by the user is kept",
			tolerance:         time.Minute,
			receivedAt:        sent.Add(time.Second),
			messageTimestamp:  "2020-01-01T00:00:00.000Z",
			expectedTimestamp: "2020-01-01T00:00:00.000Z",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			event := types.TransformerEvent{Message: types.SingularEventT{}}
			if tc.messageTimestamp != "" {
				event.Message["timestamp"] = tc.messageTimestamp
			}
			singularEvent := tc.singularEvent
			if singularEvent == nil {
				singularEvent = types.SingularEventT{"originalTimestamp": originalTimestamp, "sentAt": sentAt}
			}
			enhanceWithTimeFields(&event, singularEvent, tc.receivedAt, tc.tolerance)
			require.Equal(t, tc.expectedTimestamp, event.Message["timestamp"])
		})
	}
}

func TestStoreMessageMerge(t *testing.T) {
	sm1 := &storeMessage{
		statusList:    []*jobsdb.JobStatusT{{JobID: 1}},
		destJobs:      []*jobsdb.JobT{{JobID: 1}},
		batchDestJobs: []*jobsdb.JobT{{JobID: 1}},
		procErrorJobsByDestID: map[string][]procErrorJob{
			"1": {{JobT: &jobsdb.JobT{JobID: 1}}},
		},
		routerDestIDs:       []string{"1"},
		reportMetrics:       []*reportingtypes.PUReportedMetric{{}},
		sourceDupStats:      map[dupStatKey]int{{sourceID: "1"}: 1},
		dedupKeys:           map[string]struct{}{"1": {}},
		totalEvents:         1,
		trackedUsersReports: []*trackedusers.UsersReport{{WorkspaceID: sampleWorkspaceID}},
	}

	sm2 := &storeMessage{
		statusList:    []*jobsdb.JobStatusT{{JobID: 2}},
		destJobs:      []*jobsdb.JobT{{JobID: 2}},
		batchDestJobs: []*jobsdb.JobT{{JobID: 2}},
		procErrorJobsByDestID: map[string][]procErrorJob{
			"2": {{JobT: &jobsdb.JobT{JobID: 2}}},
		},
		routerDestIDs:       []string{"2"},
		reportMetrics:       []*reportingtypes.PUReportedMetric{{}},
		sourceDupStats:      map[dupStatKey]int{{sourceID: "1"}: 2},
		dedupKeys:           map[string]struct{}{"2": {}},
		totalEvents:         1,
		trackedUsersReports: []*trackedusers.UsersReport{{WorkspaceID: sampleWorkspaceID}, {WorkspaceID: sampleWorkspaceID}},
	}

	sm3 := &storeMessage{
		ctx:                 context.Background(),
		trackedUsersReports: []*trackedusers.UsersReport{{WorkspaceID: sampleWorkspaceID}, {WorkspaceID: sampleWorkspaceID}},
		statusList:          []*jobsdb.JobStatusT{{JobID: 3}},
		destJobs:            []*jobsdb.JobT{{JobID: 3}},
		batchDestJobs:       []*jobsdb.JobT{{JobID: 3}},
		droppedJobs:         []*jobsdb.JobT{{JobID: 3}},
		procErrorJobsByDestID: map[string][]procErrorJob{
			"3": {{JobT: &jobsdb.JobT{JobID: 3}}},
		},
		routerDestIDs:  []string{"3"},
		reportMetrics:  []*reportingtypes.PUReportedMetric{{}},
		sourceDupStats: map[dupStatKey]int{{sourceID: "1"}: 3},
		dedupKeys:      map[string]struct{}{"3": {}},
		totalEvents:    1,
		traces:         map[string]stats.Tags{},
	}

	merged := storeMessage{
		procErrorJobsByDestID: map[string][]procErrorJob{},
		sourceDupStats:        map[dupStatKey]int{},
		dedupKeys:             map[string]struct{}{},
		start:                 time.UnixMicro(99999999),
	}

	merged.merge(sm1)
	require.Len(t, merged.statusList, 1, "status list should have 1 element")
	require.Len(t, merged.destJobs, 1, "dest jobs should have 1 element")
	require.Len(t, merged.batchDestJobs, 1, "batch dest jobs should have 1 element")
	require.Len(t, merged.procErrorJobsByDestID, 1, "proc error jobs by dest id should have 1 element")
	require.Len(t, merged.routerDestIDs, 1, "router dest ids should have 1 element")
	require.Len(t, merged.reportMetrics, 1, "report metrics should have 1 element")
	require.Len(t, merged.sourceDupStats, 1, "source dup stats should have 1 element")
	require.Len(t, merged.dedupKeys, 1, "dedup keys should have 1 element")
	require.Len(t, merged.trackedUsersReports, 1, "trackedUsersReports should have 1 element")
	require.Equal(t, merged.totalEvents, 1, "total events should be 1")

	merged.merge(sm2)
	require.Len(t, merged.statusList, 2, "status list should have 2 elements")
	require.Len(t, merged.destJobs, 2, "dest jobs should have 2 elements")
	require.Len(t, merged.batchDestJobs, 2, "batch dest jobs should have 2 elements")
	require.Len(t, merged.procErrorJobsByDestID, 2, "proc error jobs by dest id should have 2 elements")
	require.Len(t, merged.routerDestIDs, 2, "router dest ids should have 2 elements")
	require.Len(t, merged.reportMetrics, 2, "report metrics should have 2 elements")
	require.Len(t, merged.sourceDupStats, 1, "source dup stats should have 1 element")
	require.EqualValues(t, merged.sourceDupStats[dupStatKey{sourceID: "1"}], 3)
	require.Len(t, merged.dedupKeys, 2, "dedup keys should have 2 elements")
	require.Equal(t, merged.totalEvents, 2, "total events should be 2")
	require.Len(t, merged.trackedUsersReports, 3, "trackedUsersReports should have 3 element")

	merged.merge(sm3)
	require.Equal(t, merged, storeMessage{
		trackedUsersReports: []*trackedusers.UsersReport{
			{WorkspaceID: sampleWorkspaceID},
			{WorkspaceID: sampleWorkspaceID},
			{WorkspaceID: sampleWorkspaceID},
			{WorkspaceID: sampleWorkspaceID},
			{WorkspaceID: sampleWorkspaceID},
		},
		statusList:    []*jobsdb.JobStatusT{{JobID: 1}, {JobID: 2}, {JobID: 3}},
		destJobs:      []*jobsdb.JobT{{JobID: 1}, {JobID: 2}, {JobID: 3}},
		batchDestJobs: []*jobsdb.JobT{{JobID: 1}, {JobID: 2}, {JobID: 3}},
		droppedJobs:   []*jobsdb.JobT{{JobID: 3}},
		procErrorJobsByDestID: map[string][]procErrorJob{
			"1": {{JobT: &jobsdb.JobT{JobID: 1}}},
			"2": {{JobT: &jobsdb.JobT{JobID: 2}}},
			"3": {{JobT: &jobsdb.JobT{JobID: 3}}},
		},
		routerDestIDs:  []string{"1", "2", "3"},
		reportMetrics:  []*reportingtypes.PUReportedMetric{{}, {}, {}},
		sourceDupStats: map[dupStatKey]int{{sourceID: "1"}: 6},
		dedupKeys:      map[string]struct{}{"1": {}, "2": {}, "3": {}},
		totalEvents:    3,
		start:          time.UnixMicro(99999999),
	})
}

// TestDedupReporting pins the dedup report-row emission added at the duplicate-drop
// point in preprocessStage: a single DEDUP/filtered row per drop, gated by
// proc.isReportingEnabled(), with no gateway row
// for the dropped twin and no change to the unconditional sourceDupStats counter.
func TestDedupReporting(t *testing.T) {
	dedupRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEDUP
		})
	}
	gatewayRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.GATEWAY
		})
	}

	// newDedupProcessor builds the shared fixture: a Handle with dedup and reporting
	// wired up and a MockDedup that allows only allowedIndex.
	newDedupProcessor := func(t *testing.T, enableReporting bool, allowedIndex int) (*Handle, *testContext) {
		t.Helper()
		conf := config.New()
		c := &testContext{}
		c.Setup(t)
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		processor := NewHandle(conf, transformer.NewSimpleClients())
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(false)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)

		Setup(processor, c, true /* dedup */, enableReporting, t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		processor.dedup = c.MockDedup
		c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			return map[dedup.BatchKey]bool{
				{Index: allowedIndex, Key: "message-some-id"}: true,
			}, nil
		}).AnyTimes()

		return processor, c
	}

	// runDedupPipeline drives preprocessStage -> srcHydrationStage -> pretransformStage,
	// which is where the new AssertKeysSubset(connectionDetailsMap, dedupStatusDetailsMap)
	// panics and where the CreatePUDetails(DEDUP, false, false) row is built.
	runDedupPipeline := func(t *testing.T, processor *Handle, events []mockEventData) *transformationMessage {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcHydrationMsg, err := processor.preprocessStage(
			"",
			subJob{
				ctx: ctx,
				subJobs: []*jobsdb.JobT{
					{
						UUID:      uuid.New(),
						JobID:     1,
						CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
						ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
						CustomVal: gatewayCustomVal[0],
						EventPayload: createBatchPayload(
							WriteKeyEnabled,
							"2001-01-02T02:23:45.000Z",
							events,
							createMessagePayloadWithSameMessageId,
						),
						EventCount: len(events),
						Parameters: createBatchParameters(SourceIDEnabled),
					},
				},
			},
			0,
		)
		require.NoError(t, err)

		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		transMsg, err := processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)
		return transMsg
	}

	twoDuplicates := []mockEventData{
		{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
	}

	// shared across the first two subtests.
	var sharedTransMsg *transformationMessage

	t.Run("should emit exactly one dedup filtered row for a duplicate event", func(t *testing.T) {
		processor, c := newDedupProcessor(t, true, 0)
		defer c.Finish()

		sharedTransMsg = runDedupPipeline(t, processor, twoDuplicates)

		rows := dedupRows(sharedTransMsg.reportMetrics)
		require.Len(t, rows, 1)
		row := rows[0]
		require.Equal(t, reportingtypes.DEDUP, row.PU)
		require.Equal(t, "", row.InPU)
		require.False(t, row.TerminalPU)
		require.False(t, row.InitialPU)
		require.Equal(t, jobsdb.Filtered.State, row.StatusDetail.Status)
		require.Equal(t, reportingtypes.FilterEventCode, row.StatusDetail.StatusCode)
		require.EqualValues(t, 1, row.StatusDetail.Count)
		require.Equal(t, SourceIDEnabled, row.SourceID)
	})

	t.Run("should not emit a gateway row for the deduped event", func(t *testing.T) {
		require.NotNil(t, sharedTransMsg, "requires the preceding subtest to have populated the shared run")

		rows := gatewayRows(sharedTransMsg.reportMetrics)
		require.Len(t, rows, 1, "only the surviving twin should produce a gateway row")
		require.EqualValues(t, 1, rows[0].StatusDetail.Count, "the deduped twin must not be counted in the gateway row")
	})

	t.Run("should emit no dedup row when reporting is disabled", func(t *testing.T) {
		processor, c := newDedupProcessor(t, false, 0)
		defer c.Finish()

		transMsg := runDedupPipeline(t, processor, twoDuplicates)
		require.Empty(t, dedupRows(transMsg.reportMetrics))
	})

	t.Run("should increment the duplicate counter for a deduped event", func(t *testing.T) {
		processor, c := newDedupProcessor(t, true, 0)
		defer c.Finish()
		run := runDedupPipeline(t, processor, twoDuplicates)
		require.Equal(t, 1, run.sourceDupStats[dupStatKey{sourceID: SourceIDEnabled}])
	})

	t.Run("should aggregate multiple duplicates from one source into a single dedup row", func(t *testing.T) {
		threeDuplicates := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		}
		processor, c := newDedupProcessor(t, true, 0)
		defer c.Finish()

		transMsg := runDedupPipeline(t, processor, threeDuplicates)

		rows := dedupRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		require.EqualValues(t, 2, rows[0].StatusDetail.Count)
	})
}

// TestUserSuppressionReporting exercises the USER_SUPPRESSION reporting added at the very top
// of the preprocess loop (processor.go:2055-2079): a job whose parsed EventParams.IsUserSuppressed
// is true emits a filtered/298 row under CreatePUDetails(USER_SUPPRESSION, false, false) when
// reporting is enabled, and is unconditionally dropped before bot management, event blocking,
// dedup, event schemas, archival and the GATEWAY billing metric. Modelled directly on
// TestDedupReporting.
func TestUserSuppressionReporting(t *testing.T) {
	userSuppressionRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.USER_SUPPRESSION
		})
	}
	gatewayRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.GATEWAY
		})
	}
	dedupRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEDUP
		})
	}
	botManagementRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.BOT_MANAGEMENT
		})
	}

	// createSuppressionParameters is a sibling of createBatchParameters (:5234), built as raw
	// JSON so the fixture pins the "is_user_suppressed" wire tag rather than going through a
	// Go types.EventParams literal (which would still pass even if the tag were misspelled).
	createSuppressionParameters := func(sourceID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_user_suppressed":true}`, sourceID)
	}
	createSuppressedBotParameters := func(sourceID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_user_suppressed":true,"is_bot":true}`, sourceID)
	}

	type suppressionProcessorOpts struct {
		enableDedup          bool
		enableReporting      bool
		archivalEnabled      bool
		eventSchemaV2Enabled bool
		// dedupAllowedFn, when set, overrides the default "allow everything" MockDedup.Allowed
		// behaviour. Used by the ordering test, which needs the suppressed event's own dedup key
		// to come back denied so that a broken ordering (suppression checked after dedup) would
		// be caught as a spurious DEDUP row/stat for a job that should have already been dropped.
		dedupAllowedFn func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error)
	}

	// newSuppressionProcessor builds the shared fixture, modelled on newDedupProcessor
	// (TestDedupReporting, :5887): a Handle with reporting and (optionally) dedup/archival/
	// event-schema-v2 wired up, backed by a config.Config the test can mutate.
	newSuppressionProcessor := func(t *testing.T, opts suppressionProcessorOpts) (*Handle, *testContext) {
		t.Helper()
		conf := config.New()
		c := &testContext{}
		c.Setup(t)
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		processor := NewHandle(conf, transformer.NewSimpleClients())
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(opts.archivalEnabled)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)
		if opts.eventSchemaV2Enabled {
			processor.config.eventSchemaV2Enabled = true
		}

		Setup(processor, c, opts.enableDedup, opts.enableReporting, t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		if opts.enableDedup {
			processor.dedup = c.MockDedup
			allowedFn := opts.dedupAllowedFn
			if allowedFn == nil {
				allowedFn = func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
					allowed := make(map[dedup.BatchKey]bool, len(keys))
					for _, k := range keys {
						allowed[k] = true
					}
					return allowed, nil
				}
			}
			c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(allowedFn).AnyTimes()
		}

		return processor, c
	}

	// runSuppressionPipeline drives preprocessStage -> srcHydrationStage -> pretransformStage,
	// the same three stages runDedupPipeline (TestDedupReporting) drives.
	runSuppressionPipeline := func(t *testing.T, processor *Handle, jobs []*jobsdb.JobT) *transformationMessage {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
		require.NoError(t, err)

		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		transMsg, err := processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)
		return transMsg
	}

	// job builds a single gateway job carrying one or more singular events for sourceID,
	// stamped with params (raw JSON job Parameters, e.g. from createSuppressionParameters).
	job := func(jobID int64, workspaceID string, params []byte, events []mockEventData) *jobsdb.JobT {
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				events,
				createMessagePayloadWithoutSources,
			),
			EventCount:  len(events),
			Parameters:  params,
			WorkspaceId: workspaceID,
		}
	}

	oneEvent := []mockEventData{{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
	twinEvent := []mockEventData{{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}

	t.Run("should emit exactly one user_suppression filtered row for a suppressed event", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, "", createSuppressionParameters(SourceIDEnabled), oneEvent)}
		transMsg := runSuppressionPipeline(t, processor, jobs)

		rows := userSuppressionRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		row := rows[0]
		require.Equal(t, reportingtypes.USER_SUPPRESSION, row.PU)
		require.Equal(t, "", row.InPU)
		require.False(t, row.TerminalPU)
		require.False(t, row.InitialPU)
		require.Equal(t, jobsdb.Filtered.State, row.StatusDetail.Status)
		require.Equal(t, reportingtypes.FilterEventCode, row.StatusDetail.StatusCode)
		require.EqualValues(t, 1, row.StatusDetail.Count)
		require.Equal(t, SourceIDEnabled, row.SourceID)
	})

	t.Run("should not emit a gateway row for the suppressed event", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c.Finish()

		jobs := []*jobsdb.JobT{
			job(1, "", createSuppressionParameters(SourceIDEnabled), oneEvent),
			job(2, "", createBatchParameters(SourceIDEnabled), twinEvent),
		}
		transMsg := runSuppressionPipeline(t, processor, jobs)

		require.Len(t, userSuppressionRows(transMsg.reportMetrics), 1)
		rows := gatewayRows(transMsg.reportMetrics)
		require.Len(t, rows, 1, "only the non-suppressed twin should produce a gateway row")
		require.EqualValues(t, 1, rows[0].StatusDetail.Count, "the suppressed twin must not be counted in the gateway row")
	})

	t.Run("should drop the event but emit no row when reporting is disabled", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: false})
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, "", createSuppressionParameters(SourceIDEnabled), oneEvent)}
		transMsg := runSuppressionPipeline(t, processor, jobs)

		require.Empty(t, userSuppressionRows(transMsg.reportMetrics))
		require.Empty(t, gatewayRows(transMsg.reportMetrics))
		require.Empty(t, transMsg.groupedEvents, "a reporting-disabled but still-suppressed event must not survive into groupedEvents")
		require.Zero(t, transMsg.totalEvents, "the suppressed event must still be dropped (not counted) when reporting is disabled")
	})

	t.Run("should not create a dedup row or duplicate stat for a suppressed event", func(t *testing.T) {
		// The suppressed event's own dedup key (index 0) comes back denied, as if dedup considered
		// it a duplicate. This is the discriminating part of the test: if suppression were checked
		// after dedup, this denial would produce a spurious DEDUP row/stat for a job that should
		// already have been dropped for suppression before ever reaching the dedup gate.
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = k.Index != 0
			}
			return allowed, nil
		}
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{
			enableReporting: true, enableDedup: true, dedupAllowedFn: dedupAllowedFn,
		})
		defer c.Finish()

		sameMessageIDEvents := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		}
		suppressedJob := &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     1,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{sameMessageIDEvents[0]},
				createMessagePayloadWithSameMessageId,
			),
			EventCount: 1,
			Parameters: createSuppressionParameters(SourceIDEnabled),
		}
		normalJob := &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     2,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{sameMessageIDEvents[1]},
				createMessagePayloadWithSameMessageId,
			),
			EventCount: 1,
			Parameters: createBatchParameters(SourceIDEnabled),
		}

		transMsg := runSuppressionPipeline(t, processor, []*jobsdb.JobT{suppressedJob, normalJob})

		require.Len(t, userSuppressionRows(transMsg.reportMetrics), 1)
		require.Empty(t, dedupRows(transMsg.reportMetrics))
		require.Empty(t, transMsg.sourceDupStats)
	})

	t.Run("should take precedence over bot management for an event carrying both parameters", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, "", createSuppressedBotParameters(SourceIDEnabled), oneEvent)}
		transMsg := runSuppressionPipeline(t, processor, jobs)

		rows := userSuppressionRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		require.Equal(t, reportingtypes.USER_SUPPRESSION, rows[0].PU)
		require.Empty(t, botManagementRows(transMsg.reportMetrics))
	})

	t.Run("should not archive or event-schema a suppressed event", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{
			enableReporting:      true,
			archivalEnabled:      true,
			eventSchemaV2Enabled: true,
		})
		defer c.Finish()

		var archivedJobs, schemaJobs []*jobsdb.JobT
		c.mockArchivalDB.EXPECT().
			WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).
			Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)
		c.mockArchivalDB.EXPECT().
			StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
			Times(1).
			Do(func(_ context.Context, _ jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
				archivedJobs = jobs
			})
		c.mockEventSchemasDB.EXPECT().
			WithStoreSafeTx(gomock.Any(), gomock.Any()).Times(1).
			Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)
		c.mockEventSchemasDB.EXPECT().
			StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).
			Times(1).
			Do(func(_ context.Context, _ jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
				schemaJobs = jobs
			})

		jobs := []*jobsdb.JobT{
			job(1, sampleWorkspaceID, createSuppressionParameters(SourceIDEnabled), oneEvent),
			job(2, sampleWorkspaceID, createBatchParameters(SourceIDEnabled), twinEvent),
		}
		_ = runSuppressionPipeline(t, processor, jobs)

		require.Len(t, archivedJobs, 1)
		require.Equal(t, jobs[1].UUID, archivedJobs[0].UUID, "only the non-suppressed twin should reach archival")
		require.Len(t, schemaJobs, 1)
		require.Equal(t, jobs[1].UUID, schemaJobs[0].UUID, "only the non-suppressed twin should reach event schemas")
	})

	t.Run("should aggregate multiple suppressed events from one source into a single row", func(t *testing.T) {
		processor, c := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c.Finish()

		threeEvents := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		}
		jobs := []*jobsdb.JobT{job(1, "", createSuppressionParameters(SourceIDEnabled), threeEvents)}
		transMsg := runSuppressionPipeline(t, processor, jobs)

		rows := userSuppressionRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		require.EqualValues(t, 3, rows[0].StatusDetail.Count)
	})

	t.Run("should leave a batch with no suppressed events unchanged", func(t *testing.T) {
		buildJobs := func() []*jobsdb.JobT {
			return []*jobsdb.JobT{job(1, "", createBatchParameters(SourceIDEnabled), oneEvent)}
		}

		processor1, c1 := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c1.Finish()
		run1 := runSuppressionPipeline(t, processor1, buildJobs())

		processor2, c2 := newSuppressionProcessor(t, suppressionProcessorOpts{enableReporting: true})
		defer c2.Finish()
		run2 := runSuppressionPipeline(t, processor2, buildJobs())

		require.Empty(t, userSuppressionRows(run1.reportMetrics))
		require.ElementsMatch(t, run1.reportMetrics, run2.reportMetrics)
	})
}

// TestGatewayIngestedReporting exercises the gw_ingested reporting added at the very top
// of the preprocess loop (processor.go:2059-2079), above the IsUserSuppressed check: every event
// accumulates a succeeded/200 row under CreatePUDetails(gw_ingested, false, false),
// gated by proc.isReportingEnabled(),
// regardless of whether it later survives suppression/bot/blocking/dedup. Modelled directly on
// TestUserSuppressionReporting.
func TestGatewayIngestedReporting(t *testing.T) {
	gatewayIngestedRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.GATEWAY_INGESTED
		})
	}
	gatewayRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.GATEWAY
		})
	}
	userSuppressionRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.USER_SUPPRESSION
		})
	}
	eventBlockingRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_BLOCKING
		})
	}
	dedupRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEDUP
		})
	}
	botManagementRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.BOT_MANAGEMENT
		})
	}
	sumCount := func(rows []*reportingtypes.PUReportedMetric) int64 {
		var total int64
		for _, r := range rows {
			total += r.StatusDetail.Count
		}
		return total
	}

	// createSuppressionParameters, createBotParameters and createBlockedParameters are raw-JSON
	// param builders, siblings of createSuppressionParameters/createSuppressedBotParameters in
	// TestUserSuppressionReporting, pinning the "is_bot"/"bot_action"/"is_event_blocked" wire tags
	// (processor/types.EventParams:335-336) rather than going through a Go types.EventParams literal.
	createSuppressionParameters := func(sourceID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_user_suppressed":true}`, sourceID)
	}
	createBotParameters := func(sourceID, botAction string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_bot":true,"bot_action":%q}`, sourceID, botAction)
	}
	createBlockedParameters := func(sourceID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_event_blocked":true}`, sourceID)
	}

	type gatewayIngestedProcessorOpts struct {
		enableDedup     bool
		enableReporting bool
		// dedupAllowedFn, when set, overrides the default "allow everything" MockDedup.Allowed
		// behaviour, letting a case deny specific dedup keys by index (assigned in job-list order,
		// see processor.go:1996-2000).
		dedupAllowedFn func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error)
	}

	// newGatewayIngestedProcessor builds the shared fixture, modelled on newSuppressionProcessor
	// (TestUserSuppressionReporting, :6107): a Handle with reporting and (optionally) dedup wired
	// up.
	newGatewayIngestedProcessor := func(t *testing.T, opts gatewayIngestedProcessorOpts) (*Handle, *testContext) {
		t.Helper()
		conf := config.New()
		c := &testContext{}
		c.Setup(t)
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		processor := NewHandle(conf, transformer.NewSimpleClients())
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(false)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)

		Setup(processor, c, opts.enableDedup, opts.enableReporting, t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		if opts.enableDedup {
			processor.dedup = c.MockDedup
			allowedFn := opts.dedupAllowedFn
			if allowedFn == nil {
				allowedFn = func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
					allowed := make(map[dedup.BatchKey]bool, len(keys))
					for _, k := range keys {
						allowed[k] = true
					}
					return allowed, nil
				}
			}
			c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(allowedFn).AnyTimes()
		}

		return processor, c
	}

	// runGatewayIngestedPipeline drives preprocessStage -> srcHydrationStage -> pretransformStage,
	// the same three stages runSuppressionPipeline (TestUserSuppressionReporting) drives.
	runGatewayIngestedPipeline := func(t *testing.T, processor *Handle, jobs []*jobsdb.JobT) *transformationMessage {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
		require.NoError(t, err)

		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		transMsg, err := processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)
		return transMsg
	}

	// job builds a single gateway job carrying one or more singular events for sourceID, stamped
	// with params (raw JSON job Parameters) and rendered with eventCreator (defaults to
	// createMessagePayloadWithoutSources when nil).
	job := func(jobID int64, params []byte, events []mockEventData, eventCreator func(mockEventData) string) *jobsdb.JobT {
		if eventCreator == nil {
			eventCreator = createMessagePayloadWithoutSources
		}
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				events,
				eventCreator,
			),
			EventCount: len(events),
			Parameters: params,
		}
	}

	// payloadWithType is a sibling of createMessagePayloadWithoutSources that stamps a "type"
	// field from e.params["type"] (default "track"), letting a case vary the eventType leg of
	// updateMetricMaps' sdkey (status:StatusCode:eventName:eventType) to exercise per-type row
	// splitting.
	payloadWithType := func(e mockEventData) string {
		eventType := e.params["type"]
		if eventType == "" {
			eventType = "track"
		}
		return fmt.Sprintf(
			`{"rudderId":"some-rudder-id","messageId":"message-%s","some-property":"property-%s",`+
				`"originalTimestamp":%q,"sentAt":%q,"type":%q,"context":{}}`,
			e.id, e.id, e.originalTimestamp, e.sentAt, eventType,
		)
	}

	oneEvent := []mockEventData{{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}

	t.Run("should emit one gw_ingested succeeded row for an ordinary event", func(t *testing.T) {
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{enableReporting: true})
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabled), oneEvent, nil)}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		rows := gatewayIngestedRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		row := rows[0]
		require.Equal(t, reportingtypes.GATEWAY_INGESTED, row.PU)
		require.Equal(t, "", row.InPU)
		require.False(t, row.TerminalPU)
		require.False(t, row.InitialPU)
		require.Equal(t, jobsdb.Succeeded.State, row.StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, row.StatusDetail.StatusCode)
		require.EqualValues(t, 1, row.StatusDetail.Count)
		require.Equal(t, SourceIDEnabled, row.SourceID)
	})

	t.Run("should emit no gw_ingested row when reporting is disabled", func(t *testing.T) {
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{enableReporting: false})
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabled), oneEvent, nil)}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		require.Empty(t, gatewayIngestedRows(transMsg.reportMetrics))
	})

	t.Run("should count every event in a mixed batch, including the ones it drops", func(t *testing.T) {
		// One event of each drop kind (suppressed, dropped bot, blocked, deduped) plus two
		// ordinary events. dedupAllowedFn denies only the duplicate job's event (index 3: the
		// dedup index is assigned in job-list order, one per singular event, see
		// processor.go:1996-2000). If the gw_ingested emission ever drifts below one of the
		// preprocess loop's `continue`s, sum(Count) here falls short of the total.
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = k.Index != 3
			}
			return allowed, nil
		}
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{
			enableReporting: true, enableDedup: true, dedupAllowedFn: dedupAllowedFn,
		})
		defer c.Finish()

		suppressedEvent := []mockEventData{{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		botDropEvent := []mockEventData{{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		blockedEvent := []mockEventData{{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		dupEvent := []mockEventData{{id: "4", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		ordinaryEvent1 := []mockEventData{{id: "5", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		ordinaryEvent2 := []mockEventData{{id: "6", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}

		jobs := []*jobsdb.JobT{
			job(1, createSuppressionParameters(SourceIDEnabled), suppressedEvent, nil),
			job(2, createBotParameters(SourceIDEnabled, reportingtypes.DropBotEventAction), botDropEvent, nil),
			job(3, createBlockedParameters(SourceIDEnabled), blockedEvent, nil),
			job(4, createBatchParameters(SourceIDEnabled), dupEvent, nil),
			job(5, createBatchParameters(SourceIDEnabled), ordinaryEvent1, nil),
			job(6, createBatchParameters(SourceIDEnabled), ordinaryEvent2, nil),
		}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		require.EqualValues(t, 6, sumCount(gatewayIngestedRows(transMsg.reportMetrics)),
			"every event, dropped or not, must be counted at the gw_ingested site")

		gatewayIngestedTotal := sumCount(gatewayIngestedRows(transMsg.reportMetrics))
		droppedTotal := sumCount(userSuppressionRows(transMsg.reportMetrics)) +
			sumCount(eventBlockingRows(transMsg.reportMetrics)) +
			sumCount(dedupRows(transMsg.reportMetrics)) +
			sumCount(lo.Filter(botManagementRows(transMsg.reportMetrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
				return m.StatusDetail.Status == jobsdb.Filtered.State
			}))
		require.EqualValues(t, gatewayIngestedTotal-droppedTotal, sumCount(gatewayRows(transMsg.reportMetrics)),
			"gw_ingested minus every drop-site count must equal the surviving gateway count")
	})

	t.Run("should leave the gateway billing row's StatusCode at 0", func(t *testing.T) {
		// The GATEWAY site is the only reporting call in the loop that never sets
		// reportingEvent.StatusCode itself: it inherits whatever the shared struct holds. A
		// missing reset at the gw_ingested site would not mislabel the billing row, it would
		// fork it into a second bucket keyed on the leaked StatusCode.
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = k.Index != 1
			}
			return allowed, nil
		}
		suppressedEvent := []mockEventData{{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		dupEvent := []mockEventData{{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		ordinaryEvent := []mockEventData{{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		buildJobs := func() []*jobsdb.JobT {
			return []*jobsdb.JobT{
				job(1, createSuppressionParameters(SourceIDEnabled), suppressedEvent, nil),
				job(2, createBatchParameters(SourceIDEnabled), dupEvent, nil),
				job(3, createBatchParameters(SourceIDEnabled), ordinaryEvent, nil),
			}
		}

		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{
			enableReporting: true, enableDedup: true, dedupAllowedFn: dedupAllowedFn,
		})
		defer c.Finish()
		run := runGatewayIngestedPipeline(t, processor, buildJobs())

		gwRows := gatewayRows(run.reportMetrics)
		require.Len(t, gwRows, 1)
		require.EqualValues(t, 0, gwRows[0].StatusDetail.StatusCode)
		require.True(t, gwRows[0].InitialPU)
		require.Equal(t, "", gwRows[0].InPU)
		require.EqualValues(t, 1, gwRows[0].StatusDetail.Count, "only the ordinary event reaches the gateway billing site")

		require.Len(t, userSuppressionRows(run.reportMetrics), 1)
		require.Equal(t, reportingtypes.FilterEventCode, userSuppressionRows(run.reportMetrics)[0].StatusDetail.StatusCode,
			"the set-then-reset at the gw_ingested site must not corrupt the suppression row below it")
		require.Len(t, dedupRows(run.reportMetrics), 1)
		require.Equal(t, reportingtypes.FilterEventCode, dedupRows(run.reportMetrics)[0].StatusDetail.StatusCode,
			"the set-then-reset at the gw_ingested site must not corrupt the dedup row below it")
	})

	t.Run("should aggregate events of the same name and type from one source into a single row, and split rows by event type", func(t *testing.T) {
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{enableReporting: true})
		defer c.Finish()

		trackEvents := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
			{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
		}
		identifyEvents := []mockEventData{
			{id: "4", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "identify"}},
			{id: "5", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "identify"}},
		}
		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDEnabled), append(trackEvents, identifyEvents...), payloadWithType),
		}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		rows := gatewayIngestedRows(transMsg.reportMetrics)
		require.Len(t, rows, 2, "one row per distinct event type")

		byType := lo.SliceToMap(rows, func(r *reportingtypes.PUReportedMetric) (string, int64) {
			return r.StatusDetail.EventType, r.StatusDetail.Count
		})
		require.EqualValues(t, 3, byType["track"])
		require.EqualValues(t, 2, byType["identify"])
	})

	t.Run("should count a flagged-but-not-dropped bot event exactly once in both gw_ingested and gateway", func(t *testing.T) {
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{enableReporting: true})
		defer c.Finish()

		flaggedEvent := []mockEventData{{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
		jobs := []*jobsdb.JobT{job(1, createBotParameters(SourceIDEnabled, reportingtypes.FlagBotEventAction), flaggedEvent, nil)}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		rows := gatewayIngestedRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1, rows[0].StatusDetail.Count)

		// The bot-flag path also emits a second GATEWAY row from the enricher map
		// (status "bot_flagged"), unrelated to this slice; isolate the billing row (status
		// "succeeded") to check the gw_ingested emission did not fork or duplicate it.
		billingGwRows := lo.Filter(gatewayRows(transMsg.reportMetrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.Status == jobsdb.Succeeded.State
		})
		require.Len(t, billingGwRows, 1, "a flagged-but-not-dropped bot event still reaches the gateway billing site exactly once")
		require.EqualValues(t, 1, billingGwRows[0].StatusDetail.Count)
	})

	t.Run("should emit gw_ingested and dedup rows but no gateway row for a batch whose every event is deduped", func(t *testing.T) {
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = false
			}
			return allowed, nil
		}
		processor, c := newGatewayIngestedProcessor(t, gatewayIngestedProcessorOpts{
			enableReporting: true, enableDedup: true, dedupAllowedFn: dedupAllowedFn,
		})
		defer c.Finish()

		allDuplicates := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		}
		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabled), allDuplicates, nil)}
		transMsg := runGatewayIngestedPipeline(t, processor, jobs)

		rows := gatewayIngestedRows(transMsg.reportMetrics)
		require.Len(t, rows, 1)
		require.EqualValues(t, 2, rows[0].StatusDetail.Count)
		require.Len(t, dedupRows(transMsg.reportMetrics), 1)
		require.EqualValues(t, 2, dedupRows(transMsg.reportMetrics)[0].StatusDetail.Count)
		require.Empty(t, gatewayRows(transMsg.reportMetrics))
	})
}

// newVisibilityProcessor builds a Handle with dedup off and reporting optionally on, backed by
// a config.Config the test can mutate for reloadable flags (e.g.
// Reporting.userTransformerPassThroughMetrics.enabled), and returns the SimpleClients so a case
// can wire up TP/hydration/UT echo transforms.
func newVisibilityProcessor(t *testing.T, enableReporting bool) (*Handle, *config.Config, *testContext, *transformer.SimpleClients) {
	t.Helper()
	conf := config.New()
	c := &testContext{}
	c.Setup(t)
	c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

	isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
	require.NoError(t, err)

	transformerClients := transformer.NewSimpleClients()
	processor := NewHandle(conf, transformerClients)
	processor.isolationStrategy = isolationStrategy
	processor.config.archivalEnabled = config.SingleValueLoader(false)
	processor.config.enableConcurrentStore = config.SingleValueLoader(false)

	Setup(processor, c, false /* dedup */, enableReporting, t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

	return processor, conf, c, transformerClients
}

// runVisibilityPretransform drives preprocessStage -> srcHydrationStage -> pretransformStage,
// the stage where classifyDestinations runs and reports.
func runVisibilityPretransform(t *testing.T, processor *Handle, jobs []*jobsdb.JobT) *transformationMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
	require.NoError(t, err)

	preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
	require.NoError(t, err)

	transMsg, err := processor.pretransformStage("", preTransMsg)
	require.NoError(t, err)
	return transMsg
}

// runVisibilityThroughUT additionally drives userTransformStage and destinationTransformStage:
// userTransformAndFilter's own reportMetrics are only merged into the pipeline's reportMetrics
// inside destTransform, so UT rows are not observable from
// userTransformData alone.
func runVisibilityThroughUT(t *testing.T, processor *Handle, jobs []*jobsdb.JobT) *storeMessage {
	t.Helper()
	transMsg := runVisibilityPretransform(t, processor, jobs)
	utData := processor.userTransformStage("", transMsg)
	return processor.destinationTransformStage("", utData)
}

// TestDestinationVisibilityReporting exercises the fan-out reporting added for
// per-destination visibility (destination_enter / destination_filter), emitted where the
// destination filter runs, at fan-out in pretransformStage. The rows introduced here carry an
// empty inPU, like every report row. Dedup is off throughout; SourceIDEnabled's three enabled destinations
// (A, B, C — three distinct destination types plus one disabled) are reused as-is.
func TestDestinationVisibilityReporting(t *testing.T) {
	destEnterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DESTINATION_ENTER
		})
	}
	destFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DESTINATION_FILTER
		})
	}
	// sourceLevelDestFilterRows are the destination_filter rows with no destination id: the
	// zero-candidate filtered_no_destination row.
	sourceLevelDestFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(destFilterRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == ""
		})
	}
	// perDestFilterRows are the new per-destination filtered_integration/filtered_consent rows.
	perDestFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(destFilterRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID != ""
		})
	}
	tpRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.TRACKINGPLAN_VALIDATOR
		})
	}
	utRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.USER_TRANSFORMER
		})
	}

	// payload builds a singular event JSON, letting a case set an `integrations` object
	// and/or a denied-consent context (lifted from consent_test.go's TestFilterDestinations
	// shapes).
	payload := func(msgID string, integrations map[string]any, deniedConsentIDs []string) string {
		event := map[string]any{
			"rudderId":  "some-rudder-id",
			"messageId": msgID,
			"type":      "track",
			"event":     "Some Event",
		}
		if integrations != nil {
			event["integrations"] = integrations
		}
		if len(deniedConsentIDs) > 0 {
			event["context"] = map[string]any{
				"consentManagement": map[string]any{
					"deniedConsentIds": deniedConsentIDs,
				},
			}
		}
		b, err := jsonrs.Marshal(event)
		require.NoError(t, err)
		return string(b)
	}

	// job builds a gateway job carrying one or more singular events for sourceID, optionally
	// stamped with destinationID (the RETL `destination_id` job parameter that
	// jobIDToSpecificDestMapOnly reads, processor.go:1997-1999).
	job := func(jobID int64, sourceID, destinationID string, singularPayloads []string) *jobsdb.JobT {
		params := map[string]any{"source_id": sourceID}
		if destinationID != "" {
			params["destination_id"] = destinationID
		}
		paramBytes, err := jsonrs.Marshal(params)
		require.NoError(t, err)
		batch := strings.Join(singularPayloads, ",")
		eventPayload := fmt.Appendf(nil, `{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":"2001-01-02T02:23:45.000Z"}`, WriteKeyEnabled, batch)
		return &jobsdb.JobT{
			UUID:         uuid.New(),
			JobID:        jobID,
			CreatedAt:    time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal:    gatewayCustomVal[0],
			EventPayload: eventPayload,
			EventCount:   len(singularPayloads),
			Parameters:   paramBytes,
		}
	}

	// echoTrackingPlan and echoHydration pass events through unchanged, letting a source's
	// TP/hydration configuration flip sourcePipelineSteps on without needing a real
	// transformer response shape per case.
	echoTrackingPlan := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}
	// nolint:unparam // signature is dictated by SimpleClients.WithDynamicSrcHydration
	echoHydration := func(_ context.Context, req types.SrcHydrationRequest) (types.SrcHydrationResponse, error) {
		return types.SrcHydrationResponse{Batch: req.Batch}, nil
	}
	echoUserTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}

	// denyConsentFor sets B's oneTrustCookieCategories consent map directly
	// (consent_test.go's TestFilterDestinations builds these maps the same way, just from
	// scratch rather than after Setup). SourceIDEnabled's three
	// destinations carry no consent config out of the box, so this is the only way to make
	// one of them consent-deniable without a new backend-config fixture.
	denyConsentFor := func(processor *Handle, destinationID, category string) {
		processor.config.configSubscriberLock.Lock()
		defer processor.config.configSubscriberLock.Unlock()
		processor.config.oneTrustConsentCategoriesMap[destinationID] = []string{category}
	}

	allDestOptOut := map[string]any{"All": false}

	t.Run("a three-destination source produces three succeeded/200 destination_enter rows with distinct non-empty destination ids", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := destEnterRows(msg.reportMetrics)
		require.Len(t, rows, 3)
		ids := lo.Map(rows, func(r *reportingtypes.PUReportedMetric, _ int) string { return r.DestinationID })
		require.ElementsMatch(t, []string{DestinationIDEnabledA, DestinationIDEnabledB, DestinationIDEnabledC}, ids)
		for _, r := range rows {
			require.False(t, r.TerminalPU)
			require.False(t, r.InitialPU)
			require.Equal(t, "", r.InPU, "destination_enter rows carry an empty inPU (field slated for deprecation)")
			require.EqualValues(t, 1, r.StatusDetail.Count)
			require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
			require.Equal(t, reportingtypes.SuccessEventCode, r.StatusDetail.StatusCode)
		}
	})

	t.Run("destination_enter is emitted for excluded candidates as well as survivors", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", map[string]any{"enabled-destination-c-definition-display-name": false}, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := destEnterRows(msg.reportMetrics)
		require.Len(t, rows, 3, "excluded candidate C must still get an enter row")
		ids := lo.Map(rows, func(r *reportingtypes.PUReportedMetric, _ int) string { return r.DestinationID })
		require.ElementsMatch(t, []string{DestinationIDEnabledA, DestinationIDEnabledB, DestinationIDEnabledC}, ids)
	})

	t.Run("destination_enter is emitted for a forked destination that produces no inline clone", func(t *testing.T) {
		processor, conf, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Processor.DestinationIsolation.enabledDestinations."+DestinationIDEnabledC, true)
		processor.procDB = c.mockGatewayJobsDB

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := destEnterRows(msg.reportMetrics)
		require.Len(t, rows, 3, "the forked destination still gets an enter row")
		require.Len(t, msg.groupedEvents, 2, "only A and B are cloned inline")
		require.Len(t, msg.forkedJobs, 1, "C is siphoned to a forked job instead")
	})

	t.Run("no destination_enter row when reporting is disabled", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, false)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		require.Empty(t, destEnterRows(msg.reportMetrics))
	})

	// sharedConsentRun is populated by the headline acceptance scenario below and reused by
	// the candidate-semantics invariant subtest that follows it.
	var sharedConsentRun *transformationMessage

	t.Run("consent excluding one of three destinations yields three enter rows, exactly one filtered_consent/298 row, and clones to the other two", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()
		denyConsentFor(processor, DestinationIDEnabledB, "cat-1")

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", nil, []string{"cat-1"})})}
		msg := runVisibilityPretransform(t, processor, jobs)
		sharedConsentRun = msg

		enterRows := destEnterRows(msg.reportMetrics)
		require.Len(t, enterRows, 3)

		filterRows := perDestFilterRows(msg.reportMetrics)
		require.Len(t, filterRows, 1)
		require.Equal(t, DestinationIDEnabledB, filterRows[0].DestinationID)
		require.Equal(t, reportingtypes.FilteredConsentStatus, filterRows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.FilterEventCode, filterRows[0].StatusDetail.StatusCode)
		require.Equal(t, "", filterRows[0].InPU)

		require.ElementsMatch(t, []string{
			getKeyFromSourceAndDest(SourceIDEnabled, DestinationIDEnabledA),
			getKeyFromSourceAndDest(SourceIDEnabled, DestinationIDEnabledC),
		}, lo.Keys(msg.groupedEvents))
	})

	t.Run("per source and destination, destination_enter equals clones produced plus filtered_*", func(t *testing.T) {
		require.NotNil(t, sharedConsentRun, "requires the preceding subtest to have populated the shared run")

		enterCount := len(destEnterRows(sharedConsentRun.reportMetrics))
		filteredCount := len(perDestFilterRows(sharedConsentRun.reportMetrics)) + len(sourceLevelDestFilterRows(sharedConsentRun.reportMetrics))
		cloneCount := lo.SumBy(lo.Values(sharedConsentRun.groupedEvents), func(events []types.TransformerEvent) int { return len(events) })

		require.Equal(t, enterCount, cloneCount+filteredCount)
	})

	t.Run("an integrations-opt-out-of-everything event yields three enter plus three filtered_integration rows and no source-level filtered row", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", allDestOptOut, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		require.Len(t, destEnterRows(msg.reportMetrics), 3)
		filterRows := perDestFilterRows(msg.reportMetrics)
		require.Len(t, filterRows, 3)
		for _, r := range filterRows {
			require.Equal(t, reportingtypes.FilteredIntegrationStatus, r.StatusDetail.Status)
		}
		require.Empty(t, sourceLevelDestFilterRows(msg.reportMetrics))
	})

	t.Run("a zero-candidate event emits filtered_no_destination/298 with empty destination id", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		// SourceIDDisabled has no destinations configured — reused as-is, no new fixture.
		jobs := []*jobsdb.JobT{job(1, SourceIDDisabled, "", []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := sourceLevelDestFilterRows(msg.reportMetrics)
		require.Len(t, rows, 1)
		require.Equal(t, "", rows[0].DestinationID)
		require.Equal(t, reportingtypes.FilteredNoDestinationStatus, rows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.FilterEventCode, rows[0].StatusDetail.StatusCode)
		require.Equal(t, "", rows[0].InPU)
	})

	t.Run("a RETL event whose stamped destination is unavailable emits filtered_no_destination and no rows for the source's other destinations", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "not-connected-destination-id", []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := sourceLevelDestFilterRows(msg.reportMetrics)
		require.Len(t, rows, 1)
		require.Equal(t, reportingtypes.FilteredNoDestinationStatus, rows[0].StatusDetail.Status)
		require.Empty(t, perDestFilterRows(msg.reportMetrics))
		require.Empty(t, destEnterRows(msg.reportMetrics))
		require.Empty(t, msg.groupedEvents, "the source's other destinations A, B, C must not produce rows or clones for this copy")
	})

	t.Run("a RETL event stamped for an available destination emits exactly one destination_enter row and none for the source's other destinations", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, DestinationIDEnabledA, []string{payload("m1", nil, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)

		rows := destEnterRows(msg.reportMetrics)
		require.Len(t, rows, 1)
		require.Equal(t, DestinationIDEnabledA, rows[0].DestinationID)
		require.Equal(t, []string{getKeyFromSourceAndDest(SourceIDEnabled, DestinationIDEnabledA)}, lo.Keys(msg.groupedEvents))
	})

	t.Run("no per-destination row when reporting is disabled", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, false)
		defer c.Finish()
		denyConsentFor(processor, DestinationIDEnabledB, "cat-1")

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "", []string{payload("m1", nil, []string{"cat-1"})})}
		msg := runVisibilityPretransform(t, processor, jobs)

		require.Empty(t, destFilterRows(msg.reportMetrics))
	})

	t.Run("a zero-surviving-destination event reaches tracking-plan validation and appears in TP metrics", func(t *testing.T) {
		processor, _, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicTrackingPlanValidate(echoTrackingPlan)

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabledTp, "", []string{payload("m1", allDestOptOut, nil)})}
		msg := runVisibilityPretransform(t, processor, jobs)
		require.NotEmpty(t, tpRows(msg.reportMetrics), "an event with no surviving destination still reaches tracking-plan validation")
	})

	t.Run("every report row carries an empty inPU even when hydration, tracking-plan validation and a user transformation ran", func(t *testing.T) {
		processor, _, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicSrcHydration(echoHydration)
		transformerClients.WithDynamicTrackingPlanValidate(echoTrackingPlan)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		jobs := []*jobsdb.JobT{job(1, SourceIDHydrationTp, "", []string{payload("m1", nil, nil)})}
		utMsg := runVisibilityThroughUT(t, processor, jobs)

		require.NotEmpty(t, tpRows(utMsg.reportMetrics))
		require.NotEmpty(t, utRows(utMsg.reportMetrics))
		require.NotEmpty(t, destEnterRows(utMsg.reportMetrics))
		require.NotEmpty(t, lo.Filter(utMsg.reportMetrics, func(r *reportingtypes.PUReportedMetric, _ int) bool {
			return r.PU == reportingtypes.EVENT_FILTER && r.DestinationID == DestinationIDEnabledA
		}))
		for _, r := range utMsg.reportMetrics {
			require.Empty(t, r.InPU, "%s/%s", r.PU, r.StatusDetail.Status)
		}
	})
}

// TestUserTransformerPassThroughReporting covers the user_transformer pass-through rows emitted
// from the no-transformation branch of userTransformAndFilter, gated by
// Reporting.userTransformerPassThroughMetrics.enabled. SourceIDEnabled's destinations A and C
// have no Transformation configured and take the pass-through branch; B has one Transformation
// and always runs the real UT block, which this test must leave untouched.
func TestUserTransformerPassThroughReporting(t *testing.T) {
	utRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.USER_TRANSFORMER
		})
	}
	utRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(utRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == destinationID
		})
	}
	// nonUTForAC isolates the pre-existing event_filter/dest_transformer rows for A and C, so a
	// case can confirm the pass-through addition leaves them untouched.
	nonUTForAC := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU != reportingtypes.USER_TRANSFORMER &&
				(m.DestinationID == DestinationIDEnabledA || m.DestinationID == DestinationIDEnabledC)
		})
	}

	// payload builds a singular track event JSON, letting a case set the event name and an
	// `integrations` object.
	payload := func(msgID, eventName string, integrations map[string]any) string {
		event := map[string]any{
			"rudderId":  "some-rudder-id",
			"messageId": msgID,
			"type":      "track",
			"event":     eventName,
		}
		if integrations != nil {
			event["integrations"] = integrations
		}
		b, err := jsonrs.Marshal(event)
		require.NoError(t, err)
		return string(b)
	}

	// job builds a gateway job carrying one or more singular events for sourceID.
	job := func(jobID int64, sourceID string, singularPayloads []string) *jobsdb.JobT {
		params := map[string]any{"source_id": sourceID}
		paramBytes, err := jsonrs.Marshal(params)
		require.NoError(t, err)
		batch := strings.Join(singularPayloads, ",")
		eventPayload := fmt.Appendf(nil, `{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":"2001-01-02T02:23:45.000Z"}`, WriteKeyEnabled, batch)
		return &jobsdb.JobT{
			UUID:         uuid.New(),
			JobID:        jobID,
			CreatedAt:    time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal:    gatewayCustomVal[0],
			EventPayload: eventPayload,
			EventCount:   len(singularPayloads),
			Parameters:   paramBytes,
		}
	}

	echoUserTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}
	// dropUserTransform echoes every event except the one whose message id is msgID. Dropping
	// it silently (no FailedEvents entry) makes the UT success count smaller than the input
	// count, so getDiffMetrics has a nonzero diff to report for B.
	dropUserTransform := func(msgID string) func(context.Context, []types.TransformerEvent) types.Response {
		return func(_ context.Context, events []types.TransformerEvent) types.Response {
			kept := lo.Filter(events, func(e types.TransformerEvent, _ int) bool {
				return e.Metadata.MessageID != msgID
			})
			return types.Response{
				Events: lo.Map(kept, func(e types.TransformerEvent, _ int) types.TransformerResponse {
					return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
				}),
			}
		}
	}

	twoEventsSameName := func() []*jobsdb.JobT {
		return []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "Some Event", nil),
			payload("m2", "Some Event", nil),
		})}
	}

	t.Run("with the flag off (default) no user_transformer row is emitted for a destination without a transformation", func(t *testing.T) {
		processor, _, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, utRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA))
		require.Empty(t, utRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC))
		require.NotEmpty(t, utRowsFor(storeMsg.reportMetrics, DestinationIDEnabledB),
			"B has a Transformation and reports regardless of the flag, showing the harness reached the UT stage")
	})

	t.Run("with the flag on each zero-transformation destination gets one succeeded/200 user_transformer row per event", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		for _, destID := range []string{DestinationIDEnabledA, DestinationIDEnabledC} {
			rows := utRowsFor(storeMsg.reportMetrics, destID)
			require.Len(t, rows, 1, "destination %s", destID)
			r := rows[0]
			require.Equal(t, destID, r.DestinationID)
			require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
			require.Equal(t, reportingtypes.SuccessEventCode, r.StatusDetail.StatusCode)
			require.Equal(t, "", r.InPU)
			require.False(t, r.InitialPU)
			require.False(t, r.TerminalPU)
			require.EqualValues(t, 2, r.StatusDetail.Count)
		}
	})

	t.Run("with the flag on no aborted, filtered or diff user_transformer row is emitted for a zero-transformation destination", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		for _, destID := range []string{DestinationIDEnabledA, DestinationIDEnabledC} {
			rows := utRowsFor(storeMsg.reportMetrics, destID)
			require.NotEmpty(t, rows)
			for _, r := range rows {
				require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
			}
		}
	})

	t.Run("with the flag on events with different event names yield one row per event name with counts summing to the events that entered", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "Event One", nil),
			payload("m2", "Event Two", nil),
		})}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		for _, destID := range []string{DestinationIDEnabledA, DestinationIDEnabledC} {
			rows := utRowsFor(storeMsg.reportMetrics, destID)
			require.Len(t, rows, 2, "destination %s", destID)
			var total int64
			for _, r := range rows {
				require.EqualValues(t, 1, r.StatusDetail.Count)
				total += r.StatusDetail.Count
			}
			require.EqualValues(t, 2, total)
		}
	})

	t.Run("with the flag on an event excluded from one destination gets no row for that destination", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "Some Event", map[string]any{"enabled-destination-c-definition-display-name": false}),
		})}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		aRows := utRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, aRows, 1)
		require.EqualValues(t, 1, aRows[0].StatusDetail.Count)
		require.Empty(t, utRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC))
	})

	t.Run("with the flag on the rows for a destination with a transformation are unchanged, including diff rows", func(t *testing.T) {
		off, _, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		transformerClientsOff.WithDynamicUserTransform(dropUserTransform("m2"))
		offMsg := runVisibilityThroughUT(t, off, twoEventsSameName())

		on, conf, cOn, transformerClientsOn := newVisibilityProcessor(t, true)
		defer cOn.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClientsOn.WithDynamicUserTransform(dropUserTransform("m2"))
		onMsg := runVisibilityThroughUT(t, on, twoEventsSameName())

		bRowsOff := utRowsFor(offMsg.reportMetrics, DestinationIDEnabledB)
		diffRows := lo.Filter(bRowsOff, func(r *reportingtypes.PUReportedMetric, _ int) bool {
			return r.StatusDetail.Status == reportingtypes.DiffStatus
		})
		require.NotEmpty(t, diffRows, "the dropped event must produce a diff row for B, or the comparison below is vacuous")

		bRowsOn := utRowsFor(onMsg.reportMetrics, DestinationIDEnabledB)
		require.ElementsMatch(t, bRowsOff, bRowsOn)
	})

	t.Run("with the flag on event_filter and dest_transformer rows for zero-transformation destinations are unchanged", func(t *testing.T) {
		off, _, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		transformerClientsOff.WithDynamicUserTransform(echoUserTransform)
		offMsg := runVisibilityThroughUT(t, off, twoEventsSameName())

		on, conf, cOn, transformerClientsOn := newVisibilityProcessor(t, true)
		defer cOn.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClientsOn.WithDynamicUserTransform(echoUserTransform)
		onMsg := runVisibilityThroughUT(t, on, twoEventsSameName())

		require.ElementsMatch(t, nonUTForAC(offMsg.reportMetrics), nonUTForAC(onMsg.reportMetrics))
	})

	t.Run("toggling the flag at runtime on the same handle takes effect without a restart", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		buildJob := func(jobID int64, msgID string) []*jobsdb.JobT {
			return []*jobsdb.JobT{job(jobID, SourceIDEnabled, []string{payload(msgID, "Some Event", nil)})}
		}

		msg1 := runVisibilityThroughUT(t, processor, buildJob(1, "m1"))
		require.Empty(t, utRowsFor(msg1.reportMetrics, DestinationIDEnabledA))

		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		msg2 := runVisibilityThroughUT(t, processor, buildJob(2, "m2"))
		require.NotEmpty(t, utRowsFor(msg2.reportMetrics, DestinationIDEnabledA))

		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", false)
		msg3 := runVisibilityThroughUT(t, processor, buildJob(3, "m3"))
		require.Empty(t, utRowsFor(msg3.reportMetrics, DestinationIDEnabledA))
	})

	t.Run("with the flag on but reporting disabled no user_transformer row is emitted", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, false)
		defer c.Finish()
		conf.Set("Reporting.userTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, utRows(storeMsg.reportMetrics))
	})
}

// routerTransformFeatures fakes the transformer features service so a case can force
// RouterTransform to true for chosen destination types, without setting up gomock
// expectations for every other method on the real interface.
type routerTransformFeatures struct {
	transformerFeaturesService.FeaturesService
	destTypes []string
}

func (r routerTransformFeatures) RouterTransform(destType string) bool {
	return slices.Contains(r.destTypes, destType)
}

// TestDestTransformerPassThroughReporting covers the dest_transformer pass-through rows
// emitted from the branch of destTransform that does not run the destination transformer
// (transformAt == "none", or transformAt == "router" with router transform supported), gated
// by Reporting.destTransformerPassThroughMetrics.enabled. SourceIDEnabled's destination C has
// transformAtV1 "none" configured on its definition and takes the pass-through branch; A and B
// have no such override and run the real dest_transformer block unless a subtest points A at
// router transform, which this test must leave untouched for B. B additionally carries a Transformation, so echoUserTransform is wired
// throughout to keep B flowing.
func TestDestTransformerPassThroughReporting(t *testing.T) {
	dtRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER
		})
	}
	dtRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(dtRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == destinationID
		})
	}
	efSucceededFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_FILTER &&
				m.DestinationID == destinationID &&
				m.StatusDetail.Status == jobsdb.Succeeded.State
		})
	}
	efAbortedFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_FILTER &&
				m.DestinationID == destinationID &&
				m.StatusDetail.Status == jobsdb.Aborted.State
		})
	}
	sumCount := func(rows []*reportingtypes.PUReportedMetric) int64 {
		return lo.SumBy(rows, func(r *reportingtypes.PUReportedMetric) int64 { return r.StatusDetail.Count })
	}

	// payload builds a singular event JSON of the given type, letting a case set the event
	// name (empty renders an identify event that carries none).
	payload := func(msgID, eventType, eventName string) string {
		event := map[string]any{
			"rudderId":  "some-rudder-id",
			"messageId": msgID,
			"type":      eventType,
		}
		if eventName != "" {
			event["event"] = eventName
		}
		b, err := jsonrs.Marshal(event)
		require.NoError(t, err)
		return string(b)
	}

	// job builds a gateway job carrying one or more singular events for sourceID, merging in
	// any extra source-level parameters (for example source_job_run_id).
	job := func(jobID int64, sourceID string, singularPayloads []string, extraParams map[string]any) *jobsdb.JobT {
		params := map[string]any{"source_id": sourceID}
		maps.Copy(params, extraParams)
		paramBytes, err := jsonrs.Marshal(params)
		require.NoError(t, err)
		batch := strings.Join(singularPayloads, ",")
		eventPayload := fmt.Appendf(nil, `{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":"2001-01-02T02:23:45.000Z"}`, WriteKeyEnabled, batch)
		return &jobsdb.JobT{
			UUID:         uuid.New(),
			JobID:        jobID,
			CreatedAt:    time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal:    gatewayCustomVal[0],
			EventPayload: eventPayload,
			EventCount:   len(singularPayloads),
			Parameters:   paramBytes,
		}
	}

	echoUserTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}
	// echoDestTransform stands in for the real destination transformer so a processor-path
	// destination produces a succeeded dest_transformer row instead of an empty response.
	echoDestTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200}
			}),
		}
	}
	// recordingDestTransform behaves like echoDestTransform but also records the destination
	// IDs of every event it is invoked with, so a case can assert a destination's events never
	// reached it.
	recordingDestTransform := func(calledDestIDs *[]string, mu *sync.Mutex) func(context.Context, []types.TransformerEvent) types.Response {
		return func(ctx context.Context, events []types.TransformerEvent) types.Response {
			mu.Lock()
			for _, e := range events {
				*calledDestIDs = append(*calledDestIDs, e.Metadata.DestinationID)
			}
			mu.Unlock()
			return echoDestTransform(ctx, events)
		}
	}

	twoEventsSameName := func() []*jobsdb.JobT {
		return []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "track", "Some Event"),
			payload("m2", "track", "Some Event"),
		}, nil)}
	}

	// withRouterTransformOverride points destination A at "router" and makes the transformer
	// features service report router-transform support for it, so A takes the pass-through
	// branch of destTransform without the destination transformer being called.
	withRouterTransformOverride := func(processor *Handle, conf *config.Config) {
		conf.Set("Processor.enabled-destination-a-definition-name.transformAt", "router")
		processor.transformerFeaturesService = routerTransformFeatures{
			FeaturesService: transformerFeaturesService.NewNoOpService(),
			destTypes:       []string{"enabled-destination-a-definition-name"},
		}
	}

	t.Run("with the flag off (default) no dest_transformer row is emitted for a destination without a destination transformation", func(t *testing.T) {
		processor, _, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC))
		require.NotEmpty(t, dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA),
			"destination A runs the real dest_transformer block and reports from it")
	})

	t.Run("with the flag on a transformAt none destination gets one succeeded/200 dest_transformer row with an empty inPU", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		rows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.Len(t, rows, 1)
		r := rows[0]
		require.Equal(t, reportingtypes.DEST_TRANSFORMER, r.PU)
		require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, r.StatusDetail.StatusCode)
		require.Equal(t, "", r.InPU)
		require.False(t, r.InitialPU)
		require.False(t, r.TerminalPU)
		require.Equal(t, SourceIDEnabled, r.SourceID)
		require.Equal(t, DestinationIDEnabledC, r.DestinationID)
		require.Equal(t, "Some Event", r.StatusDetail.EventName)
		require.Equal(t, "track", r.StatusDetail.EventType)
		require.EqualValues(t, 2, r.StatusDetail.Count)

		for _, r := range rows {
			require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
		}
	})

	t.Run("with the flag on counts are keyed per event name and type and sum to the event_filter succeeded count for that destination", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "track", "Event One"),
			payload("m2", "track", "Event One"),
			payload("m3", "track", "Event Two"),
			payload("m4", "identify", ""),
		}, nil)}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		type eventKey struct{ name, typ string }
		cRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.Len(t, cRows, 3)

		dtByKey := make(map[eventKey]int64)
		for _, r := range cRows {
			dtByKey[eventKey{r.StatusDetail.EventName, r.StatusDetail.EventType}] += r.StatusDetail.Count
		}
		efByKey := make(map[eventKey]int64)
		for _, r := range efSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledC) {
			efByKey[eventKey{r.StatusDetail.EventName, r.StatusDetail.EventType}] += r.StatusDetail.Count
		}

		require.ElementsMatch(t, lo.Keys(dtByKey), lo.Keys(efByKey))
		for k, count := range dtByKey {
			require.Equal(t, efByKey[k], count, "key %+v", k)
		}
		require.EqualValues(t, 4, lo.Sum(lo.Values(dtByKey)))
		require.EqualValues(t, 4, lo.Sum(lo.Values(efByKey)))
	})

	t.Run("with the flag on only events that survived the event filter get a pass-through row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		conf.Set("drain.jobRunIDs", []string{"job_run_id_drained"})
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		jobs := []*jobsdb.JobT{
			job(1, SourceIDEnabled, []string{payload("m1", "track", "Some Event")}, map[string]any{"source_job_run_id": "job_run_id_drained"}),
			job(2, SourceIDEnabled, []string{payload("m2", "track", "Some Event")}, map[string]any{"source_job_run_id": "job_run_id_kept"}),
		}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		cRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.EqualValues(t, 1, sumCount(cRows))
		for _, r := range cRows {
			require.Equal(t, "job_run_id_kept", r.SourceJobRunID)
		}

		require.EqualValues(t, 1, sumCount(efSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledC)))

		abortedRows := efAbortedFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.NotEmpty(t, abortedRows, "the drained job is reported as aborted by event_filter")
		for _, r := range abortedRows {
			require.Equal(t, reportingtypes.DrainEventCode, r.StatusDetail.StatusCode)
		}
	})

	t.Run("a transformAt router destination with router transform enabled gets the pass-through row and the destination transformer is not called", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		withRouterTransformOverride(processor, conf)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		var mu sync.Mutex
		var calledDestIDs []string
		transformerClients.WithDynamicDestinationTransform(recordingDestTransform(&calledDestIDs, &mu))

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		rows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 1)
		require.Equal(t, jobsdb.Succeeded.State, rows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, rows[0].StatusDetail.StatusCode)
		require.Equal(t, "", rows[0].InPU)
		require.EqualValues(t, 2, rows[0].StatusDetail.Count)

		mu.Lock()
		require.NotContains(t, calledDestIDs, DestinationIDEnabledA)
		mu.Unlock()
		require.Contains(t, storeMsg.routerDestIDs, DestinationIDEnabledA,
			"the event must have continued on to the router, not been dropped")
	})

	t.Run("a transformAt processor destination produces exactly the same dest_transformer rows with the flag on as with it off", func(t *testing.T) {
		off, _, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		transformerClientsOff.WithDynamicUserTransform(echoUserTransform)
		transformerClientsOff.WithDynamicDestinationTransform(echoDestTransform)
		offMsg := runVisibilityThroughUT(t, off, twoEventsSameName())

		on, conf, cOn, transformerClientsOn := newVisibilityProcessor(t, true)
		defer cOn.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClientsOn.WithDynamicUserTransform(echoUserTransform)
		transformerClientsOn.WithDynamicDestinationTransform(echoDestTransform)
		onMsg := runVisibilityThroughUT(t, on, twoEventsSameName())

		for _, destID := range []string{DestinationIDEnabledA, DestinationIDEnabledB} {
			offRows := dtRowsFor(offMsg.reportMetrics, destID)
			require.NotEmpty(t, offRows, "destination %s reports dest_transformer rows with the flag off", destID)
			onRows := dtRowsFor(onMsg.reportMetrics, destID)
			require.ElementsMatch(t, offRows, onRows)
		}
	})

	t.Run("the transformAt override forces a destination to none and it gets the pass-through row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		conf.Set("Processor.enabled-destination-a-definition-name.transformAt", "none")
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		var mu sync.Mutex
		var calledDestIDs []string
		transformerClients.WithDynamicDestinationTransform(recordingDestTransform(&calledDestIDs, &mu))

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		rows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 1)
		require.Equal(t, jobsdb.Succeeded.State, rows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, rows[0].StatusDetail.StatusCode)
		require.Equal(t, "", rows[0].InPU)
		require.EqualValues(t, 2, rows[0].StatusDetail.Count)

		mu.Lock()
		require.NotContains(t, calledDestIDs, DestinationIDEnabledA)
		mu.Unlock()
	})

	t.Run("a batch mixing none, router-transform and processor destinations gets the right dest_transformer rows for each", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		withRouterTransformOverride(processor, conf)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		cRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.Len(t, cRows, 1)
		require.Equal(t, jobsdb.Succeeded.State, cRows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, cRows[0].StatusDetail.StatusCode)
		require.Equal(t, "", cRows[0].InPU)
		require.EqualValues(t, 2, cRows[0].StatusDetail.Count)

		aRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, aRows, 1)
		require.Equal(t, jobsdb.Succeeded.State, aRows[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.SuccessEventCode, aRows[0].StatusDetail.StatusCode)
		require.Equal(t, "", aRows[0].InPU)
		require.EqualValues(t, 2, aRows[0].StatusDetail.Count)

		bRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledB)
		require.NotEmpty(t, bRows)

		offProcessor, offConf, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		withRouterTransformOverride(offProcessor, offConf)
		transformerClientsOff.WithDynamicUserTransform(echoUserTransform)
		transformerClientsOff.WithDynamicDestinationTransform(echoDestTransform)
		offMsg := runVisibilityThroughUT(t, offProcessor, twoEventsSameName())

		require.ElementsMatch(t, dtRowsFor(offMsg.reportMetrics, DestinationIDEnabledB), bRows)
	})

	t.Run("with the flag on every row other than the pass-through rows is identical to a flag-off run", func(t *testing.T) {
		off, _, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		transformerClientsOff.WithDynamicUserTransform(echoUserTransform)
		transformerClientsOff.WithDynamicDestinationTransform(echoDestTransform)
		offMsg := runVisibilityThroughUT(t, off, twoEventsSameName())

		on, conf, cOn, transformerClientsOn := newVisibilityProcessor(t, true)
		defer cOn.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClientsOn.WithDynamicUserTransform(echoUserTransform)
		transformerClientsOn.WithDynamicDestinationTransform(echoDestTransform)
		onMsg := runVisibilityThroughUT(t, on, twoEventsSameName())

		isPassThrough := func(m *reportingtypes.PUReportedMetric) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER && m.DestinationID == DestinationIDEnabledC
		}
		onWithoutPassThrough := lo.Filter(onMsg.reportMetrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return !isPassThrough(m)
		})
		require.ElementsMatch(t, offMsg.reportMetrics, onWithoutPassThrough)

		offPassThrough := lo.Filter(offMsg.reportMetrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return isPassThrough(m)
		})
		require.Empty(t, offPassThrough)
	})

	t.Run("toggling the flag at runtime on the same handle takes effect without a restart", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		buildJob := func(jobID int64, msgID string) []*jobsdb.JobT {
			return []*jobsdb.JobT{job(jobID, SourceIDEnabled, []string{payload(msgID, "track", "Some Event")}, nil)}
		}

		msg1 := runVisibilityThroughUT(t, processor, buildJob(1, "m1"))
		require.Empty(t, dtRowsFor(msg1.reportMetrics, DestinationIDEnabledC))

		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		msg2 := runVisibilityThroughUT(t, processor, buildJob(2, "m2"))
		require.NotEmpty(t, dtRowsFor(msg2.reportMetrics, DestinationIDEnabledC))

		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", false)
		msg3 := runVisibilityThroughUT(t, processor, buildJob(3, "m3"))
		require.Empty(t, dtRowsFor(msg3.reportMetrics, DestinationIDEnabledC))
	})

	t.Run("with the flag on but reporting disabled no dest_transformer row is emitted", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, false)
		defer c.Finish()
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtRows(storeMsg.reportMetrics))
	})
}

// TestDestTransformerDiffReporting covers the DEST_TRANSFORMER diff rows emitted from the real
// (non pass-through) destTransform block, gated by Reporting.destTransformerDiffMetrics.enabled.
// Destination transformation can multiplex (one input event yields several output events, or
// fewer), so succeeded + aborted + filtered need not equal the stage's input; a diff row accounts
// for the gap, mirroring the existing USER_TRANSFORMER diff. SourceIDEnabled's destination A has
// no Transformation and no transformAtV1 override, so it takes the real DT block and is the only
// destination whose transform is multiplexed in these cases. B is MINIO with a Transformation and
// also takes the real DT block, but is kept 1:1 throughout to show the diff is destination-scoped.
// C has transformAtV1 "none" and takes the pass-through arm added in the previous slice, which
// must never reach the diff.
func TestDestTransformerDiffReporting(t *testing.T) {
	dtDiffRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER && m.StatusDetail.Status == reportingtypes.DiffStatus
		})
	}
	dtDiffRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(dtDiffRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == destinationID
		})
	}
	dtRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER
		})
	}
	dtRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(dtRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == destinationID
		})
	}
	dtSucceededFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(dtRowsFor(metrics, destinationID), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.Status == jobsdb.Succeeded.State
		})
	}
	efSucceededFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_FILTER &&
				m.DestinationID == destinationID &&
				m.StatusDetail.Status == jobsdb.Succeeded.State
		})
	}
	efAbortedFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_FILTER &&
				m.DestinationID == destinationID &&
				m.StatusDetail.Status == jobsdb.Aborted.State
		})
	}
	sumCount := func(rows []*reportingtypes.PUReportedMetric) int64 {
		return lo.SumBy(rows, func(r *reportingtypes.PUReportedMetric) int64 { return r.StatusDetail.Count })
	}

	// payload builds a singular event JSON of the given type, letting a case set the event
	// name (empty renders an identify event that carries none).
	payload := func(msgID, eventType, eventName string) string {
		event := map[string]any{
			"rudderId":  "some-rudder-id",
			"messageId": msgID,
			"type":      eventType,
		}
		if eventName != "" {
			event["event"] = eventName
		}
		b, err := jsonrs.Marshal(event)
		require.NoError(t, err)
		return string(b)
	}

	// job builds a gateway job carrying one or more singular events for sourceID, merging in
	// any extra source-level parameters (for example source_job_run_id).
	job := func(jobID int64, sourceID string, singularPayloads []string, extraParams map[string]any) *jobsdb.JobT {
		params := map[string]any{"source_id": sourceID}
		maps.Copy(params, extraParams)
		paramBytes, err := jsonrs.Marshal(params)
		require.NoError(t, err)
		batch := strings.Join(singularPayloads, ",")
		eventPayload := fmt.Appendf(nil, `{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":"2001-01-02T02:23:45.000Z"}`, WriteKeyEnabled, batch)
		return &jobsdb.JobT{
			UUID:         uuid.New(),
			JobID:        jobID,
			CreatedAt:    time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal:    gatewayCustomVal[0],
			EventPayload: eventPayload,
			EventCount:   len(singularPayloads),
			Parameters:   paramBytes,
		}
	}

	echoUserTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}
	// dropUserTransform echoes every event except the one whose message id is msgID. Dropping
	// it silently (no FailedEvents entry) makes the UT success count smaller than the input
	// count, so getDiffMetrics has a nonzero diff to report for B.
	dropUserTransform := func(msgID string) func(context.Context, []types.TransformerEvent) types.Response {
		return func(_ context.Context, events []types.TransformerEvent) types.Response {
			kept := lo.Filter(events, func(e types.TransformerEvent, _ int) bool {
				return e.Metadata.MessageID != msgID
			})
			return types.Response{
				Events: lo.Map(kept, func(e types.TransformerEvent, _ int) types.TransformerResponse {
					return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
				}),
			}
		}
	}
	// echoDestTransform stands in for the real destination transformer so a processor-path
	// destination produces a succeeded dest_transformer row instead of an empty response.
	echoDestTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200}
			}),
		}
	}

	twoEventsSameName := func() []*jobsdb.JobT {
		return []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "track", "Some Event"),
			payload("m2", "track", "Some Event"),
		}, nil)}
	}

	// withRouterTransformOverride points destination A at "router" and makes the transformer
	// features service report router-transform support for it, so destTransform's out-of-scope
	// branch excludes A.
	withRouterTransformOverride := func(processor *Handle, conf *config.Config) {
		conf.Set("Processor.enabled-destination-a-definition-name.transformAt", "router")
		processor.transformerFeaturesService = routerTransformFeatures{
			FeaturesService: transformerFeaturesService.NewNoOpService(),
			destTypes:       []string{"enabled-destination-a-definition-name"},
		}
	}

	// destTransformForA sends only destination A's events through fn, so a case can multiplex
	// A's output while every other destination (notably B) stays 1:1 through echoDestTransform.
	destTransformForA := func(fn func(context.Context, []types.TransformerEvent) types.Response) func(context.Context, []types.TransformerEvent) types.Response {
		return func(ctx context.Context, events []types.TransformerEvent) types.Response {
			aEvents := lo.Filter(events, func(e types.TransformerEvent, _ int) bool {
				return e.Metadata.DestinationID == DestinationIDEnabledA
			})
			otherEvents := lo.Filter(events, func(e types.TransformerEvent, _ int) bool {
				return e.Metadata.DestinationID != DestinationIDEnabledA
			})
			aResp := fn(ctx, aEvents)
			otherResp := echoDestTransform(ctx, otherEvents)
			return types.Response{
				Events:       append(aResp.Events, otherResp.Events...),
				FailedEvents: append(aResp.FailedEvents, otherResp.FailedEvents...),
			}
		}
	}

	// duplicate emits two succeeded outputs per input event, giving the stage more output
	// events than it was given.
	duplicate := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.FlatMap(events, func(e types.TransformerEvent, _ int) []types.TransformerResponse {
				return []types.TransformerResponse{
					{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
					{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
				}
			}),
		}
	}

	// dropMsg echoes every event except the one with the given message id. The dropped event
	// lands in neither Events nor FailedEvents, so it silently disappears from the stage.
	dropMsg := func(msgID string) func(context.Context, []types.TransformerEvent) types.Response {
		return func(_ context.Context, events []types.TransformerEvent) types.Response {
			kept := lo.Filter(events, func(e types.TransformerEvent, _ int) bool {
				return e.Metadata.MessageID != msgID
			})
			return types.Response{
				Events: lo.Map(kept, func(e types.TransformerEvent, _ int) types.TransformerResponse {
					return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200}
				}),
			}
		}
	}

	const flagKey = "Reporting.destTransformerDiffMetrics.enabled"

	t.Run("with the flag off (default) a multiplexing destination transformation emits no diff row and the dest_transformer succeeded row is unchanged", func(t *testing.T) {
		processor, _, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(destTransformForA(duplicate))

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtDiffRows(storeMsg.reportMetrics))

		rows := dtSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 1)
		r := rows[0]
		require.Equal(t, reportingtypes.DEST_TRANSFORMER, r.PU)
		require.Equal(t, "", r.InPU)
		require.Equal(t, reportingtypes.SuccessEventCode, r.StatusDetail.StatusCode)
		require.Equal(t, "Some Event", r.StatusDetail.EventName)
		require.Equal(t, "track", r.StatusDetail.EventType)
		require.False(t, r.InitialPU)
		require.False(t, r.TerminalPU)
		require.EqualValues(t, 4, r.StatusDetail.Count)
	})

	t.Run("with the flag on a destination transformation that returns more events than it was given emits a positive diff row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(destTransformForA(duplicate))

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		rows := dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 1)
		r := rows[0]
		require.Equal(t, reportingtypes.DEST_TRANSFORMER, r.PU)
		require.Equal(t, "", r.InPU)
		require.Equal(t, reportingtypes.DiffStatus, r.StatusDetail.Status)
		require.Equal(t, 0, r.StatusDetail.StatusCode)
		require.EqualValues(t, 2, r.StatusDetail.Count)
		require.Equal(t, SourceIDEnabled, r.SourceID)
		require.Equal(t, DestinationIDEnabledA, r.DestinationID)
		require.Equal(t, "enabled-destination-a-definition-id", r.DestinationDefinitionID)
		require.Equal(t, "Some Event", r.StatusDetail.EventName)
		require.Equal(t, "track", r.StatusDetail.EventType)
		require.False(t, r.InitialPU)
		require.False(t, r.TerminalPU)

		efCount := sumCount(efSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA))
		require.EqualValues(t, 2, efCount)
		require.EqualValues(t, efCount+2, sumCount(dtSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA)))

		require.Empty(t, dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledB), "B is kept 1:1 and must not get a diff row")
	})

	t.Run("with the flag on a destination transformation that returns fewer events than it was given emits a negative diff row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(destTransformForA(dropMsg("m2")))

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		rows := dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 1)
		require.EqualValues(t, -1, rows[0].StatusDetail.Count)
		require.Equal(t, "", rows[0].InPU)
		require.Equal(t, "Some Event", rows[0].StatusDetail.EventName)

		require.EqualValues(t, 1, sumCount(dtSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA)))
	})

	t.Run("with the flag on a one to one destination transformation emits no diff row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtDiffRows(storeMsg.reportMetrics))
		require.NotEmpty(t, dtSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA),
			"the harness must actually reach the real dest_transformer block for this assertion to mean anything")
	})

	t.Run("with the flag on aborted and filtered destination transformer outputs count toward the input", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		fn := func(_ context.Context, events []types.TransformerEvent) types.Response {
			var resp types.Response
			for _, e := range events {
				switch e.Metadata.MessageID {
				case "m1":
					resp.Events = append(
						resp.Events,
						types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
						types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
					)
				case "m2":
					resp.FailedEvents = append(resp.FailedEvents, types.TransformerResponse{Metadata: e.Metadata, StatusCode: 400, Error: "dt failed"})
				case "m3":
					resp.FailedEvents = append(resp.FailedEvents, types.TransformerResponse{Metadata: e.Metadata, StatusCode: reportingtypes.FilterEventCode})
				}
			}
			return resp
		}
		transformerClients.WithDynamicDestinationTransform(destTransformForA(fn))

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "track", "Some Event"),
			payload("m2", "track", "Some Event"),
			payload("m3", "track", "Some Event"),
		}, nil)}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		diffRows := dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, diffRows, 1)
		require.EqualValues(t, 1, diffRows[0].StatusDetail.Count)

		abortedRows := lo.Filter(dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.Status == jobsdb.Aborted.State
		})
		require.Len(t, abortedRows, 1)
		require.EqualValues(t, 1, abortedRows[0].StatusDetail.Count)

		filteredRows := lo.Filter(dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.Status == jobsdb.Filtered.State
		})
		require.Len(t, filteredRows, 1)
		require.EqualValues(t, 1, filteredRows[0].StatusDetail.Count)
	})

	t.Run("with the flag on diff rows are computed per event name and do not net out across names", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)

		fn := func(_ context.Context, events []types.TransformerEvent) types.Response {
			var resp types.Response
			for _, e := range events {
				if e.Metadata.MessageID == "m1" {
					resp.Events = append(
						resp.Events,
						types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
						types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200},
					)
				}
				// m2 (Event Two) is dropped silently: no Events entry, no FailedEvents entry.
			}
			return resp
		}
		transformerClients.WithDynamicDestinationTransform(destTransformForA(fn))

		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, []string{
			payload("m1", "track", "Event One"),
			payload("m2", "track", "Event Two"),
		}, nil)}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		rows := dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows, 2)

		byName := make(map[string]int64)
		for _, r := range rows {
			byName[r.StatusDetail.EventName] = r.StatusDetail.Count
		}
		require.EqualValues(t, 1, byName["Event One"])
		require.EqualValues(t, -1, byName["Event Two"])
	})

	t.Run("with the flag on the diff in-count is the event filter output, so events dropped by the event filter are not counted again in the diff", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		conf.Set("drain.jobRunIDs", []string{"job_run_id_drained"})
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)

		jobs := []*jobsdb.JobT{
			job(1, SourceIDEnabled, []string{payload("m1", "track", "Some Event")}, map[string]any{"source_job_run_id": "job_run_id_drained"}),
			job(2, SourceIDEnabled, []string{payload("m2", "track", "Some Event")}, map[string]any{"source_job_run_id": "job_run_id_kept"}),
		}
		storeMsg := runVisibilityThroughUT(t, processor, jobs)

		require.Empty(t, dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA),
			"a wrong in-count would produce a -1 row keyed to the drained job run id")

		abortedRows := efAbortedFor(storeMsg.reportMetrics, DestinationIDEnabledA)
		require.NotEmpty(t, abortedRows, "the drained job is reported as aborted by event_filter")
		for _, r := range abortedRows {
			require.Equal(t, reportingtypes.DrainEventCode, r.StatusDetail.StatusCode)
		}
		require.EqualValues(t, 1, sumCount(dtSucceededFor(storeMsg.reportMetrics, DestinationIDEnabledA)))
	})

	t.Run("with the flag on a transformAt none destination gets only its pass-through row and no diff row", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		conf.Set("Reporting.destTransformerPassThroughMetrics.enabled", true)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(duplicate)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC))

		cRows := dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledC)
		require.Len(t, cRows, 1)
		require.Equal(t, jobsdb.Succeeded.State, cRows[0].StatusDetail.Status)
		require.Equal(t, "", cRows[0].InPU)
		require.EqualValues(t, 2, cRows[0].StatusDetail.Count)

		require.Len(t, dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA), 1,
			"A must still multiplex through the real DT block, showing the flag was live in this run")
		require.EqualValues(t, 2, dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA)[0].StatusDetail.Count)
	})

	t.Run("with the flag on a router-transform destination emits no dest_transformer row of any kind", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		conf.Set(flagKey, true)
		withRouterTransformOverride(processor, conf)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(duplicate)

		storeMsg := runVisibilityThroughUT(t, processor, twoEventsSameName())

		require.Empty(t, dtRowsFor(storeMsg.reportMetrics, DestinationIDEnabledA))
		require.Contains(t, storeMsg.routerDestIDs, DestinationIDEnabledA)

		bRows := dtDiffRowsFor(storeMsg.reportMetrics, DestinationIDEnabledB)
		require.Len(t, bRows, 1, "B still multiplexes, showing the flag was live in this run")
		require.EqualValues(t, 2, bRows[0].StatusDetail.Count)
	})

	t.Run("with the flag on every row other than the dest_transformer diff rows is identical to a flag-off run, including user_transformer diff rows", func(t *testing.T) {
		off, _, cOff, transformerClientsOff := newVisibilityProcessor(t, true)
		defer cOff.Finish()
		transformerClientsOff.WithDynamicUserTransform(dropUserTransform("m2"))
		transformerClientsOff.WithDynamicDestinationTransform(destTransformForA(duplicate))
		offMsg := runVisibilityThroughUT(t, off, twoEventsSameName())

		on, conf, cOn, transformerClientsOn := newVisibilityProcessor(t, true)
		defer cOn.Finish()
		conf.Set(flagKey, true)
		transformerClientsOn.WithDynamicUserTransform(dropUserTransform("m2"))
		transformerClientsOn.WithDynamicDestinationTransform(destTransformForA(duplicate))
		onMsg := runVisibilityThroughUT(t, on, twoEventsSameName())

		utDiffForBOff := lo.Filter(offMsg.reportMetrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.USER_TRANSFORMER &&
				m.DestinationID == DestinationIDEnabledB &&
				m.StatusDetail.Status == reportingtypes.DiffStatus
		})
		require.NotEmpty(t, utDiffForBOff, "the dropped event produces a user_transformer diff row for B")

		require.Empty(t, dtDiffRows(offMsg.reportMetrics))
		require.NotEmpty(t, dtDiffRows(onMsg.reportMetrics))

		isDTDiff := func(m *reportingtypes.PUReportedMetric) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER && m.StatusDetail.Status == reportingtypes.DiffStatus
		}
		onWithoutDTDiff := lo.Filter(onMsg.reportMetrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return !isDTDiff(m)
		})
		require.ElementsMatch(t, offMsg.reportMetrics, onWithoutDTDiff)
	})

	t.Run("toggling the flag at runtime on the same handle takes effect without a restart", func(t *testing.T) {
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		defer c.Finish()
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(destTransformForA(duplicate))

		buildJob := func(jobID int64, msgID string) []*jobsdb.JobT {
			return []*jobsdb.JobT{job(jobID, SourceIDEnabled, []string{payload(msgID, "track", "Some Event")}, nil)}
		}

		msg1 := runVisibilityThroughUT(t, processor, buildJob(1, "m1"))
		require.Empty(t, dtDiffRowsFor(msg1.reportMetrics, DestinationIDEnabledA))

		conf.Set(flagKey, true)
		msg2 := runVisibilityThroughUT(t, processor, buildJob(2, "m2"))
		rows2 := dtDiffRowsFor(msg2.reportMetrics, DestinationIDEnabledA)
		require.Len(t, rows2, 1)
		require.EqualValues(t, 1, rows2[0].StatusDetail.Count)

		conf.Set(flagKey, false)
		msg3 := runVisibilityThroughUT(t, processor, buildJob(3, "m3"))
		require.Empty(t, dtDiffRowsFor(msg3.reportMetrics, DestinationIDEnabledA))
	})
}

// TestEventFilterReasonReporting covers the event_filter reporting under
// Reporting.eventFilterReasonMetrics.enabled: filtered events are reported under the filtered
// state with one status code per reason (291 message type, 292 event name, 293 hybrid mode) and
// the event_filter succeeded rows are not reported. The responses, proc_error jobs, dropped jobs,
// job statuses, routing, stats tags and the other processing units are the same as with the flag
// off.
func TestEventFilterReasonReporting(t *testing.T) {
	const flagKey = "Reporting.eventFilterReasonMetrics.enabled"

	job := func(jobID int64, sourceID string, singularPayloads []string, extraParams map[string]any) *jobsdb.JobT {
		params := map[string]any{"source_id": sourceID}
		maps.Copy(params, extraParams)
		paramBytes, err := jsonrs.Marshal(params)
		require.NoError(t, err)
		batch := strings.Join(singularPayloads, ",")
		eventPayload := fmt.Appendf(nil, `{"writeKey":%q,"batch":[%s],"requestIP":"1.2.3.4","receivedAt":"2001-01-02T02:23:45.000Z"}`, WriteKeyEnabled, batch)
		return &jobsdb.JobT{
			UUID:         uuid.New(),
			JobID:        jobID,
			CreatedAt:    time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:     time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal:    gatewayCustomVal[0],
			EventPayload: eventPayload,
			EventCount:   len(singularPayloads),
			Parameters:   paramBytes,
		}
	}
	// raw marshals the event as is, so type and event can be non-strings.
	raw := func(event map[string]any) string {
		b, err := jsonrs.Marshal(event)
		require.NoError(t, err)
		return string(b)
	}
	echoUserTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata}
			}),
		}
	}
	echoDestTransform := func(_ context.Context, events []types.TransformerEvent) types.Response {
		return types.Response{
			Events: lo.Map(events, func(e types.TransformerEvent, _ int) types.TransformerResponse {
				return types.TransformerResponse{Output: e.Message, Metadata: e.Metadata, StatusCode: 200}
			}),
		}
	}
	sumCount := func(rows []*reportingtypes.PUReportedMetric) int64 {
		return lo.SumBy(rows, func(r *reportingtypes.PUReportedMetric) int64 { return r.StatusDetail.Count })
	}

	efRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.EVENT_FILTER
		})
	}
	efRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(efRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.DestinationID == destinationID
		})
	}
	efByStatus := func(metrics []*reportingtypes.PUReportedMetric, status string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(efRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.Status == status
		})
	}
	efByCode := func(metrics []*reportingtypes.PUReportedMetric, code int) []*reportingtypes.PUReportedMetric {
		return lo.Filter(efRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.StatusDetail.StatusCode == code
		})
	}
	reasonCodeRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(efRows(metrics), func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return lo.Contains([]int{291, 292, 293}, m.StatusDetail.StatusCode)
		})
	}
	type filteredRow struct {
		status    string
		code      int
		eventType string
		eventName string
		count     int64
	}
	filteredRows := func(rows []*reportingtypes.PUReportedMetric) []filteredRow {
		return lo.Map(rows, func(r *reportingtypes.PUReportedMetric, _ int) filteredRow {
			return filteredRow{r.StatusDetail.Status, r.StatusDetail.StatusCode, r.StatusDetail.EventType, r.StatusDetail.EventName, r.StatusDetail.Count}
		})
	}
	nonEF := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU != reportingtypes.EVENT_FILTER
		})
	}
	dtDiffRowsFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER &&
				m.StatusDetail.Status == reportingtypes.DiffStatus &&
				m.DestinationID == destinationID
		})
	}
	dtSucceededFor := func(metrics []*reportingtypes.PUReportedMetric, destinationID string) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool {
			return m.PU == reportingtypes.DEST_TRANSFORMER &&
				m.StatusDetail.Status == jobsdb.Succeeded.State &&
				m.DestinationID == destinationID
		})
	}

	// withEventFilterConfigOnA restricts destination A to the track and identify message types,
	// to the track message type in hybrid mode for web sources and to the "Allowed Event" event
	// name. B has no supported message types and C has the event filter off, so both let every
	// event through. New maps are assigned so the shared backend config is left untouched.
	withEventFilterConfigOnA := func(processor *Handle) {
		processor.config.configSubscriberLock.Lock()
		defer processor.config.configSubscriberLock.Unlock()
		dests := slices.Clone(processor.config.sourceIdDestinationMap[SourceIDEnabled])
		for i := range dests {
			if dests[i].ID != DestinationIDEnabledA {
				continue
			}
			dests[i].DestinationDefinition.Config = map[string]any{
				"supportedMessageTypes": []any{"track", "identify"},
				"hybridModeCloudEventsFilter": map[string]any{
					"web": map[string]any{"messageType": []any{"track"}},
				},
			}
			dests[i].Config = map[string]any{
				"connectionMode":    "hybrid",
				"listOfConversions": []any{map[string]any{"conversions": "Allowed Event"}},
			}
		}
		processor.config.sourceIdDestinationMap[SourceIDEnabled] = dests
		src := processor.config.sourceIdSourceMap[SourceIDEnabled]
		src.SourceDefinition.Type = "web"
		processor.config.sourceIdSourceMap[SourceIDEnabled] = src
	}

	// mixedBatch returns a job whose events cover every event_filter outcome on destination A
	// and a second job that is drained.
	mixedBatch := func(jobIDBase int64, prefix string) []*jobsdb.JobT {
		event := func(id string, fields map[string]any) string {
			e := map[string]any{"rudderId": "some-rudder-id", "messageId": prefix + id}
			maps.Copy(e, fields)
			return raw(e)
		}
		return []*jobsdb.JobT{
			job(jobIDBase, SourceIDEnabled, []string{
				event("pass", map[string]any{"type": "track", "event": "Allowed Event"}),
				event("type", map[string]any{"type": "page"}),
				event("hybrid", map[string]any{"type": "identify"}),
				event("name", map[string]any{"type": "track", "event": "Other Event"}),
				event("invtype", map[string]any{"type": 123}),
				event("invevent", map[string]any{"type": "track", "event": 123}),
			}, map[string]any{"source_job_run_id": "run-kept"}),
			job(jobIDBase+1, SourceIDEnabled, []string{
				event("drained", map[string]any{"type": "track", "event": "Allowed Event"}),
			}, map[string]any{"source_job_run_id": "run-drained"}),
		}
	}

	newMixedProcessor := func(t *testing.T, flagOn bool) (*Handle, *config.Config, *testContext) {
		t.Helper()
		processor, conf, c, transformerClients := newVisibilityProcessor(t, true)
		conf.Set("drain.jobRunIDs", []string{"run-drained"})
		conf.Set(flagKey, flagOn)
		transformerClients.WithDynamicUserTransform(echoUserTransform)
		transformerClients.WithDynamicDestinationTransform(echoDestTransform)
		withEventFilterConfigOnA(processor)
		return processor, conf, c
	}
	runMixed := func(t *testing.T, flagOn bool) *storeMessage {
		t.Helper()
		processor, _, c := newMixedProcessor(t, flagOn)
		defer c.Finish()
		return runVisibilityThroughUT(t, processor, mixedBatch(1, ""))
	}

	type rowKey struct{ eventType, eventName string }
	countsByKey := func(rows []*reportingtypes.PUReportedMetric) map[rowKey]int64 {
		out := make(map[rowKey]int64)
		for _, r := range rows {
			out[rowKey{r.StatusDetail.EventType, r.StatusDetail.EventName}] += r.StatusDetail.Count
		}
		return out
	}

	type normalisedJob struct {
		Parameters, UserID, CustomVal, WorkspaceID string
	}
	normalise := func(jobs []*jobsdb.JobT) []normalisedJob {
		return lo.Map(jobs, func(j *jobsdb.JobT, _ int) normalisedJob {
			return normalisedJob{string(j.Parameters), j.UserID, j.CustomVal, j.WorkspaceId}
		})
	}
	normaliseProcErrors := func(jobs []procErrorJob) []normalisedJob {
		return normalise(procErrorJobs(jobs))
	}
	type routedEvent struct{ destinationID, messageID string }
	routed := func(jobs []*jobsdb.JobT) []routedEvent {
		return lo.Map(jobs, func(j *jobsdb.JobT, _ int) routedEvent {
			var params map[string]any
			require.NoError(t, jsonrs.Unmarshal(j.Parameters, &params))
			destinationID, _ := params["destination_id"].(string)
			messageID, _ := params["message_id"].(string)
			return routedEvent{destinationID, messageID}
		})
	}

	t.Run("with the flag off (default) event_filter emits succeeded rows and one filtered/298 row per filtered event", func(t *testing.T) {
		msg := runMixed(t, false)

		rowsA := efRowsFor(msg.reportMetrics, DestinationIDEnabledA)
		require.EqualValues(t, 1, sumCount(efByStatus(rowsA, jobsdb.Succeeded.State)))

		filtered := efByStatus(rowsA, jobsdb.Filtered.State)
		require.Len(t, filtered, 3)
		for _, r := range filtered {
			require.EqualValues(t, 1, r.StatusDetail.Count)
			require.Equal(t, reportingtypes.FilterEventCode, r.StatusDetail.StatusCode)
		}
		require.Equal(t, map[rowKey]int64{
			{"page", ""}:             1,
			{"identify", ""}:         1,
			{"track", "Other Event"}: 1,
		}, countsByKey(filtered))

		abortedWithCode := func(code int) []*reportingtypes.PUReportedMetric {
			return lo.Filter(efByStatus(rowsA, jobsdb.Aborted.State), func(r *reportingtypes.PUReportedMetric, _ int) bool {
				return r.StatusDetail.StatusCode == code
			})
		}
		require.EqualValues(t, 2, sumCount(abortedWithCode(400)))
		drained := abortedWithCode(410)
		require.EqualValues(t, 1, sumCount(drained))
		for _, r := range drained {
			require.Equal(t, "run-drained", r.SourceJobRunID)
		}

		require.Empty(t, reasonCodeRows(msg.reportMetrics))
	})

	t.Run("with the flag on the three filtered reasons are reported under the filtered state with status codes 291, 292 and 293", func(t *testing.T) {
		msg := runMixed(t, true)
		rowsA := efRowsFor(msg.reportMetrics, DestinationIDEnabledA)

		require.ElementsMatch(t, []filteredRow{
			{"filtered", 291, "page", "", 1},
			{"filtered", 293, "identify", "", 1},
			{"filtered", 292, "track", "Other Event", 1},
		}, filteredRows(efByStatus(rowsA, jobsdb.Filtered.State)))
	})

	t.Run("with the flag on no event_filter row carries status code 298", func(t *testing.T) {
		msg := runMixed(t, true)
		require.Empty(t, efByCode(msg.reportMetrics, 298))
	})

	t.Run("with the flag on no event_filter succeeded row is emitted for any destination", func(t *testing.T) {
		msg := runMixed(t, true)

		require.Empty(t, efByStatus(msg.reportMetrics, jobsdb.Succeeded.State))
		require.Contains(t, msg.routerDestIDs, DestinationIDEnabledA)
		require.Contains(t, msg.routerDestIDs, DestinationIDEnabledC)
		require.NotEmpty(t, msg.batchDestJobs, "B's events still reach the destination stage")
	})

	t.Run("with the flag on the per-reason code rows carry the same state, initial and terminal state as the flag-off filtered rows", func(t *testing.T) {
		off := runMixed(t, false)
		on := runMixed(t, true)

		offFiltered := efByStatus(efRowsFor(off.reportMetrics, DestinationIDEnabledA), jobsdb.Filtered.State)
		require.Len(t, offFiltered, 3)
		onRows := efRowsFor(on.reportMetrics, DestinationIDEnabledA)
		for _, offRow := range offFiltered {
			matching := lo.Filter(onRows, func(r *reportingtypes.PUReportedMetric, _ int) bool {
				return r.StatusDetail.EventName == offRow.StatusDetail.EventName &&
					r.StatusDetail.EventType == offRow.StatusDetail.EventType &&
					r.StatusDetail.Status == jobsdb.Filtered.State
			})
			require.Len(t, matching, 1, "%+v", offRow.StatusDetail)
			onRow := matching[0]
			require.Equal(t, offRow.InitialPU, onRow.InitialPU)
			require.Equal(t, offRow.TerminalPU, onRow.TerminalPU)
			require.Equal(t, offRow.SourceID, onRow.SourceID)
			require.Equal(t, offRow.DestinationID, onRow.DestinationID)
			require.Equal(t, offRow.StatusDetail.Count, onRow.StatusDetail.Count)
			require.Equal(t, offRow.StatusDetail.Status, onRow.StatusDetail.Status)
			require.Equal(t, 298, offRow.StatusDetail.StatusCode)
			require.Contains(t, []int{291, 292, 293}, onRow.StatusDetail.StatusCode)
			require.Equal(t, offRow.StatusDetail.SampleResponse, onRow.StatusDetail.SampleResponse)
		}
	})

	t.Run("the reason code comes from the response reason within the 298 group, and a non-298 response with a filtered reason stays aborted with its own code", func(t *testing.T) {
		processor, _, c, _ := newVisibilityProcessor(t, true)
		defer c.Finish()

		commonMetadata := types.Metadata{SourceID: SourceIDEnabled, DestinationID: DestinationIDEnabledA}
		reasons := []struct {
			statusCode int
			reason     string
		}{
			{298, eventfilter.MessageTypeNotSupportedReason},
			{298, eventfilter.MessageEventNotSupportedReason},
			{298, eventfilter.HybridModeFilterReason},
			{298, "some unrecognised reason"},
			{400, eventfilter.MessageTypeNotSupportedReason},
		}
		var inputEvents []types.TransformerEvent
		var failedEvents []types.TransformerResponse
		eventsByMessageID := make(map[string]types.SingularEventWithReceivedAt)
		for i, r := range reasons {
			msgID := fmt.Sprintf("msg%d", i+1)
			event := types.SingularEventT{"messageId": msgID}
			metadata := commonMetadata
			metadata.MessageID = msgID
			eventsByMessageID[msgID] = types.SingularEventWithReceivedAt{SingularEvent: event, ReceivedAt: time.Now()}
			inputEvents = append(inputEvents, types.TransformerEvent{Metadata: metadata, Message: event})
			failedEvents = append(failedEvents, types.TransformerResponse{
				StatusCode: r.statusCode, Metadata: metadata, Output: event, Error: r.reason,
			})
		}

		m := processor.getNonSuccessfulMetrics(
			types.Response{FailedEvents: failedEvents},
			inputEvents,
			&commonMetadata,
			eventsByMessageID,
			reportingtypes.EVENT_FILTER,
			func(r types.TransformerResponse) int { return eventfilter.FilteredCodeForReason(r.Error) },
		)

		require.Len(t, m.failedJobs, 1)
		require.Len(t, m.failedMetrics, 1)
		require.Equal(t, jobsdb.Aborted.State, m.failedMetrics[0].StatusDetail.Status)
		require.Equal(t, 400, m.failedMetrics[0].StatusDetail.StatusCode)

		require.Len(t, m.filteredJobs, 4)
		require.ElementsMatch(
			t,
			[]int{291, 292, 293, 298},
			lo.Map(m.filteredMetrics, func(r *reportingtypes.PUReportedMetric, _ int) int { return r.StatusDetail.StatusCode }),
		)
		for _, r := range m.filteredMetrics {
			require.Equal(t, jobsdb.Filtered.State, r.StatusDetail.Status)
			require.EqualValues(t, 1, r.StatusDetail.Count)
		}
		statusCodeOf := func(j *jobsdb.JobT) any {
			var params map[string]any
			require.NoError(t, jsonrs.Unmarshal(j.Parameters, &params))
			return params["status_code"]
		}
		for _, j := range m.filteredJobs {
			require.EqualValues(t, 298, statusCodeOf(j.JobT))
		}
		require.EqualValues(t, 400, statusCodeOf(m.failedJobs[0].JobT))

		key := strings.Join([]string{
			commonMetadata.SourceID,
			commonMetadata.DestinationID,
			commonMetadata.SourceJobRunID,
			commonMetadata.EventName,
			commonMetadata.EventType,
		}, "!<<#>>!")
		require.EqualValues(t, 4, m.filteredCountMap[key])
		require.EqualValues(t, 1, m.failedCountMap[key])
	})

	t.Run("proc_error jobs, dropped jobs and gw job statuses are identical with the flag on and off", func(t *testing.T) {
		off := runMixed(t, false)
		on := runMixed(t, true)

		require.ElementsMatch(t, lo.Keys(off.procErrorJobsByDestID), lo.Keys(on.procErrorJobsByDestID))
		for destID, offJobs := range off.procErrorJobsByDestID {
			require.ElementsMatch(t, normaliseProcErrors(offJobs), normaliseProcErrors(on.procErrorJobsByDestID[destID]), destID)
		}
		require.Len(t, on.procErrorJobsByDestID[DestinationIDEnabledA], 3)
		require.Len(t, on.procErrorJobsByDestID[DestinationIDEnabledB], 1)
		require.Len(t, on.procErrorJobsByDestID[DestinationIDEnabledC], 1)

		require.ElementsMatch(t, normalise(off.droppedJobs), normalise(on.droppedJobs))
		require.Len(t, on.droppedJobs, len(off.droppedJobs))
		require.NotEmpty(t, on.droppedJobs)

		filterReasons := []string{
			eventfilter.MessageTypeNotSupportedReason,
			eventfilter.MessageEventNotSupportedReason,
			eventfilter.HybridModeFilterReason,
		}
		filteredDropped := lo.Filter(on.droppedJobs, func(j *jobsdb.JobT, _ int) bool {
			var params map[string]any
			require.NoError(t, jsonrs.Unmarshal(j.Parameters, &params))
			reason, _ := params["error"].(string)
			return params["stage"] == "event_filter" &&
				params["destination_id"] == DestinationIDEnabledA &&
				lo.Contains(filterReasons, reason)
		})
		require.Len(t, filteredDropped, 3)
		for _, j := range filteredDropped {
			var params map[string]any
			require.NoError(t, jsonrs.Unmarshal(j.Parameters, &params))
			require.EqualValues(t, 298, params["status_code"])
		}

		type status struct {
			jobID     int64
			jobState  string
			errorCode string
		}
		statuses := func(list []*jobsdb.JobStatusT) []status {
			return lo.Map(list, func(s *jobsdb.JobStatusT, _ int) status { return status{s.JobID, s.JobState, s.ErrorCode} })
		}
		require.ElementsMatch(t, statuses(off.statusList), statuses(on.statusList))
	})

	t.Run("with the flag on the same events reach the destination stage", func(t *testing.T) {
		off := runMixed(t, false)
		on := runMixed(t, true)

		require.ElementsMatch(t, off.routerDestIDs, on.routerDestIDs)
		require.ElementsMatch(t, routed(off.destJobs), routed(on.destJobs))
		require.ElementsMatch(t, routed(off.batchDestJobs), routed(on.batchDestJobs))

		var aMessages []string
		for _, r := range append(routed(on.destJobs), routed(on.batchDestJobs)...) {
			if r.destinationID == DestinationIDEnabledA {
				aMessages = append(aMessages, r.messageID)
			}
		}
		require.Equal(t, []string{"pass"}, aMessages)
	})

	t.Run("with the flag on every row outside event_filter, and every event_filter aborted row, is identical to a flag-off run", func(t *testing.T) {
		off := runMixed(t, false)
		on := runMixed(t, true)

		require.NotEmpty(t, nonEF(off.reportMetrics))
		require.ElementsMatch(t, nonEF(off.reportMetrics), nonEF(on.reportMetrics))
		require.NotEmpty(t, efByStatus(off.reportMetrics, jobsdb.Aborted.State))
		require.ElementsMatch(t, efByStatus(off.reportMetrics, jobsdb.Aborted.State), efByStatus(on.reportMetrics, jobsdb.Aborted.State))
	})

	t.Run("with the flag on filtered outcomes increment proc_filtered_counts tagged with status code 298 and never proc_error_counts, and proc_event_filter stats are unchanged", func(t *testing.T) {
		orig := stats.Default
		t.Cleanup(func() { stats.Default = orig })

		runWithStore := func(flagOn bool) *memstats.Store {
			store, err := memstats.New()
			require.NoError(t, err)
			stats.Default = store
			runMixed(t, flagOn)
			return store
		}
		type metricValue struct {
			tags  stats.Tags
			value float64
		}
		metricValues := func(store *memstats.Store, name string) []metricValue {
			return lo.Map(store.GetByName(name), func(m memstats.Metric, _ int) metricValue {
				return metricValue{m.Tags, m.Value}
			})
		}
		tagsFor := func(statusCode string) stats.Tags {
			return stats.Tags{"destName": "enabled-destination-a-definition-name", "statusCode": statusCode, "stage": "event_filter"}
		}

		off := runWithStore(false)
		on := runWithStore(true)
		for name, store := range map[string]*memstats.Store{"off": off, "on": on} {
			filtered := store.Get("proc_filtered_counts", tagsFor("298"))
			require.NotNil(t, filtered, name)
			require.EqualValues(t, 3, filtered.LastValue(), name)

			aborted400 := store.Get("proc_error_counts", tagsFor("400"))
			require.NotNil(t, aborted400, name)
			require.EqualValues(t, 2, aborted400.LastValue(), name)
			aborted410 := store.Get("proc_error_counts", tagsFor("410"))
			require.NotNil(t, aborted410, name)
			require.EqualValues(t, 1, aborted410.LastValue(), name)

			for _, m := range store.GetByName("proc_error_counts") {
				require.NotEqual(t, "298", m.Tags["statusCode"], name)
			}
			for _, m := range store.GetByName("proc_filtered_counts") {
				require.Equal(t, "298", m.Tags["statusCode"], name)
			}
		}

		require.ElementsMatch(t, metricValues(off, "proc_event_filter_in_count"), metricValues(on, "proc_event_filter_in_count"))
		require.ElementsMatch(t, metricValues(off, "proc_event_filter_out_count"), metricValues(on, "proc_event_filter_out_count"))
		require.NotEmpty(t, metricValues(on, "proc_event_filter_in_count"))
	})

	t.Run("with the flag and Reporting.destTransformerDiffMetrics.enabled both on, a one-to-one destination transformation after event-filter drops produces no diff row", func(t *testing.T) {
		processor, conf, c := newMixedProcessor(t, true)
		defer c.Finish()
		conf.Set("Reporting.destTransformerDiffMetrics.enabled", true)

		msg := runVisibilityThroughUT(t, processor, mixedBatch(1, ""))

		require.Empty(t, dtDiffRowsFor(msg.reportMetrics, DestinationIDEnabledA))
		require.EqualValues(t, 1, sumCount(dtSucceededFor(msg.reportMetrics, DestinationIDEnabledA)))
		require.Len(t, efByCode(efRowsFor(msg.reportMetrics, DestinationIDEnabledA), 291), 1)
	})

	t.Run("toggling the flag at runtime on the same handle takes effect both ways without a restart", func(t *testing.T) {
		processor, conf, c := newMixedProcessor(t, false)
		defer c.Finish()

		msg1 := runVisibilityThroughUT(t, processor, mixedBatch(1, "r1-"))
		rows1 := efRowsFor(msg1.reportMetrics, DestinationIDEnabledA)
		require.NotEmpty(t, efByStatus(rows1, jobsdb.Succeeded.State))
		require.EqualValues(t, 3, sumCount(efByStatus(rows1, jobsdb.Filtered.State)))
		require.EqualValues(t, 3, sumCount(efByCode(rows1, 298)))
		require.Empty(t, reasonCodeRows(rows1))

		conf.Set(flagKey, true)
		msg2 := runVisibilityThroughUT(t, processor, mixedBatch(10, "r2-"))
		rows2 := efRowsFor(msg2.reportMetrics, DestinationIDEnabledA)
		require.Empty(t, efByStatus(rows2, jobsdb.Succeeded.State))
		require.Empty(t, efByCode(rows2, 298))
		require.ElementsMatch(
			t,
			[]int{291, 293, 292},
			lo.Map(efByStatus(rows2, jobsdb.Filtered.State), func(r *reportingtypes.PUReportedMetric, _ int) int { return r.StatusDetail.StatusCode }),
		)

		conf.Set(flagKey, false)
		msg3 := runVisibilityThroughUT(t, processor, mixedBatch(20, "r3-"))
		rows3 := efRowsFor(msg3.reportMetrics, DestinationIDEnabledA)
		require.NotEmpty(t, efByStatus(rows3, jobsdb.Succeeded.State))
		require.EqualValues(t, 3, sumCount(efByStatus(rows3, jobsdb.Filtered.State)))
		require.EqualValues(t, 3, sumCount(efByCode(rows3, 298)))
		require.Empty(t, reasonCodeRows(rows3))
	})
}

// TestSourceOutReporting covers the source_out rows emitted in pretransformStage: one row per
// event that reaches the destination fan-out, succeeded when it has at least one candidate
// destination and filtered when it has none, gated by Reporting.sourceOutMetrics.enabled.
func TestSourceOutReporting(t *testing.T) {
	type rowFilter = func(*reportingtypes.PUReportedMetric) bool
	byPU := func(pu string) rowFilter {
		return func(m *reportingtypes.PUReportedMetric) bool { return m.PU == pu }
	}
	pick := func(metrics []*reportingtypes.PUReportedMetric, keep rowFilter) []*reportingtypes.PUReportedMetric {
		return lo.Filter(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool { return keep(m) })
	}
	withoutRows := func(metrics []*reportingtypes.PUReportedMetric, drop rowFilter) []*reportingtypes.PUReportedMetric {
		return lo.Reject(metrics, func(m *reportingtypes.PUReportedMetric, _ int) bool { return drop(m) })
	}
	isSourceOut := byPU(reportingtypes.SOURCE_OUT)
	isSourceLevelDestFilter := func(m *reportingtypes.PUReportedMetric) bool {
		return m.PU == reportingtypes.DESTINATION_FILTER && m.DestinationID == ""
	}
	sourceOutRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return pick(metrics, isSourceOut)
	}
	destEnterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return pick(metrics, byPU(reportingtypes.DESTINATION_ENTER))
	}
	destFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return pick(metrics, byPU(reportingtypes.DESTINATION_FILTER))
	}
	sourceLevelDestFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return pick(metrics, isSourceLevelDestFilter)
	}
	perDestFilterRows := func(metrics []*reportingtypes.PUReportedMetric) []*reportingtypes.PUReportedMetric {
		return pick(destFilterRows(metrics), func(m *reportingtypes.PUReportedMetric) bool { return m.DestinationID != "" })
	}
	sumCount := func(rows []*reportingtypes.PUReportedMetric) int64 {
		var total int64
		for _, r := range rows {
			total += r.StatusDetail.Count
		}
		return total
	}

	type sourceOutView struct {
		SourceID, DestinationID, InPU, Status string
		StatusCode                            int
		Count                                 int64
		InitialPU, TerminalPU                 bool
	}
	viewSourceOut := func(rows []*reportingtypes.PUReportedMetric) []sourceOutView {
		return lo.Map(rows, func(r *reportingtypes.PUReportedMetric, _ int) sourceOutView {
			return sourceOutView{
				SourceID:      r.SourceID,
				DestinationID: r.DestinationID,
				InPU:          r.InPU,
				Status:        r.StatusDetail.Status,
				StatusCode:    r.StatusDetail.StatusCode,
				Count:         r.StatusDetail.Count,
				InitialPU:     r.InitialPU,
				TerminalPU:    r.TerminalPU,
			}
		})
	}
	succeeded := func(src string, n int64) sourceOutView {
		return sourceOutView{SourceID: src, Status: jobsdb.Succeeded.State, StatusCode: reportingtypes.SuccessEventCode, Count: n}
	}
	filtered := func(src string, n int64) sourceOutView {
		return sourceOutView{SourceID: src, Status: jobsdb.Filtered.State, StatusCode: reportingtypes.FilterEventCode, Count: n}
	}

	// createSuppressionParameters builds raw job parameters carrying the is_user_suppressed flag.
	createSuppressionParameters := func(sourceID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"is_user_suppressed":true}`, sourceID)
	}

	// retlParams builds raw job parameters stamping the job for one specific destination.
	retlParams := func(sourceID, destinationID string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"destination_id":%q}`, sourceID, destinationID)
	}

	type sourceOutProcessorOpts struct {
		enableDedup     bool
		enableReporting bool
		dedupAllowedFn  func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error)
	}

	// newSourceOutProcessor returns a Handle with reporting and, optionally, dedup wired up,
	// the config it reads the reloadable flag from, and the transformer clients so a case can
	// attach a tracking-plan validator or a source hydration function.
	newSourceOutProcessor := func(t *testing.T, opts sourceOutProcessorOpts) (*Handle, *config.Config, *testContext, *transformer.SimpleClients) {
		t.Helper()
		conf := config.New()
		c := &testContext{}
		c.Setup(t)
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		transformerClients := transformer.NewSimpleClients()
		processor := NewHandle(conf, transformerClients)
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(false)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)

		Setup(processor, c, opts.enableDedup, opts.enableReporting, t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		if opts.enableDedup {
			processor.dedup = c.MockDedup
			allowedFn := opts.dedupAllowedFn
			if allowedFn == nil {
				allowedFn = func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
					allowed := make(map[dedup.BatchKey]bool, len(keys))
					for _, k := range keys {
						allowed[k] = true
					}
					return allowed, nil
				}
			}
			c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(allowedFn).AnyTimes()
		}

		return processor, conf, c, transformerClients
	}

	// runSourceOutPipeline drives preprocessStage -> srcHydrationStage -> pretransformStage.
	runSourceOutPipeline := func(t *testing.T, processor *Handle, jobs []*jobsdb.JobT) *transformationMessage {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
		require.NoError(t, err)

		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)

		transMsg, err := processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)
		return transMsg
	}

	// defaultPayload renders a singular event without an "integrations" key, so every
	// destination of the source is a candidate.
	defaultPayload := func(e mockEventData) string {
		return fmt.Sprintf(
			`{"rudderId":"some-rudder-id","messageId":"message-%s","some-property":"property-%s",`+
				`"originalTimestamp":%q,"sentAt":%q,"context":{}}`,
			e.id, e.id, e.originalTimestamp, e.sentAt,
		)
	}

	// optOutPayload opts every destination out via "integrations":{"All":false}.
	optOutPayload := func(e mockEventData) string {
		return fmt.Sprintf(
			`{"rudderId":"some-rudder-id","messageId":"message-%s","some-property":"property-%s",`+
				`"originalTimestamp":%q,"sentAt":%q,"integrations":{"All":false},"context":{}}`,
			e.id, e.id, e.originalTimestamp, e.sentAt,
		)
	}

	// job builds one gateway job with the given parameters carrying the given events, rendered
	// with eventCreator (defaultPayload when nil).
	job := func(jobID int64, params []byte, events []mockEventData, eventCreator func(mockEventData) string) *jobsdb.JobT {
		if eventCreator == nil {
			eventCreator = defaultPayload
		}
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				events,
				eventCreator,
			),
			EventCount: len(events),
			Parameters: params,
		}
	}

	// payloadWithType renders a singular event whose type comes from e.params["type"]
	// (default "track").
	payloadWithType := func(e mockEventData) string {
		eventType := e.params["type"]
		if eventType == "" {
			eventType = "track"
		}
		return fmt.Sprintf(
			`{"rudderId":"some-rudder-id","messageId":"message-%s","some-property":"property-%s",`+
				`"originalTimestamp":%q,"sentAt":%q,"type":%q,"context":{}}`,
			e.id, e.id, e.originalTimestamp, e.sentAt, eventType,
		)
	}

	eventWithID := func(id string) []mockEventData {
		return []mockEventData{{id: id, originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}}
	}
	oneEvent := eventWithID("1")
	const unavailableDestinationID = "not-connected-destination-id"

	t.Run("a source with destinations gets exactly one source_out succeeded/200 row per event, not one per destination, with empty destinationId and inPU", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabled), oneEvent, nil)}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.ElementsMatch(t, []sourceOutView{succeeded(SourceIDEnabled, 1)}, viewSourceOut(rows))
		require.Nil(t, rows[0].StatusDetail.SampleEvent)
		require.Len(t, destEnterRows(transMsg.reportMetrics), 3, "the event fans out to three destinations")
	})

	t.Run("a zero-candidate event gets one source_out filtered/298 row and no destination_filter row when the flag is on", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDDisabled), oneEvent, nil)}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.ElementsMatch(t, []sourceOutView{filtered(SourceIDDisabled, 1)}, viewSourceOut(rows))
		require.Nil(t, rows[0].StatusDetail.SampleEvent)
		require.Empty(t, destFilterRows(transMsg.reportMetrics))
		require.Empty(t, destEnterRows(transMsg.reportMetrics))
		require.Empty(t, transMsg.groupedEvents)
	})

	t.Run("a RETL event stamped for an unavailable destination gets source_out filtered and no rows for the source's other destinations", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{job(1, retlParams(SourceIDEnabled, unavailableDestinationID), oneEvent, nil)}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		require.ElementsMatch(t, []sourceOutView{filtered(SourceIDEnabled, 1)}, viewSourceOut(sourceOutRows(transMsg.reportMetrics)))
		require.Empty(t, destFilterRows(transMsg.reportMetrics))
		require.Empty(t, destEnterRows(transMsg.reportMetrics))
		require.Empty(t, transMsg.groupedEvents)
	})

	t.Run("an event every destination opts out of is source_out succeeded and keeps its per-destination filtered_integration rows", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabled), oneEvent, optOutPayload)}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		require.ElementsMatch(t, []sourceOutView{succeeded(SourceIDEnabled, 1)}, viewSourceOut(sourceOutRows(transMsg.reportMetrics)))

		allDestinations := []string{DestinationIDEnabledA, DestinationIDEnabledB, DestinationIDEnabledC}
		enterIDs := lo.Map(destEnterRows(transMsg.reportMetrics), func(r *reportingtypes.PUReportedMetric, _ int) string { return r.DestinationID })
		require.ElementsMatch(t, allDestinations, enterIDs)

		type filterTuple struct {
			DestinationID string
			Status        string
			StatusCode    int
		}
		gotFilters := lo.Map(perDestFilterRows(transMsg.reportMetrics), func(r *reportingtypes.PUReportedMetric, _ int) filterTuple {
			return filterTuple{r.DestinationID, r.StatusDetail.Status, r.StatusDetail.StatusCode}
		})
		wantFilters := lo.Map(allDestinations, func(id string, _ int) filterTuple {
			return filterTuple{id, reportingtypes.FilteredIntegrationStatus, reportingtypes.FilterEventCode}
		})
		require.ElementsMatch(t, wantFilters, gotFilters)
		require.Empty(t, sourceLevelDestFilterRows(transMsg.reportMetrics))
	})

	t.Run("with the flag off a zero-candidate event keeps its filtered_no_destination row and no source_out row, and turning the flag on only moves that row", func(t *testing.T) {
		buildJobs := func() []*jobsdb.JobT {
			return []*jobsdb.JobT{
				job(1, createBatchParameters(SourceIDEnabled), oneEvent, nil),
				job(2, createBatchParameters(SourceIDEnabled), eventWithID("2"), optOutPayload),
				job(3, createBatchParameters(SourceIDDisabled), eventWithID("3"), nil),
			}
		}

		offProcessor, _, offCtx, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer offCtx.Finish()
		off := runSourceOutPipeline(t, offProcessor, buildJobs())

		onProcessor, onConf, onCtx, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer onCtx.Finish()
		onConf.Set("Reporting.sourceOutMetrics.enabled", true)
		on := runSourceOutPipeline(t, onProcessor, buildJobs())

		require.Empty(t, sourceOutRows(off.reportMetrics))
		offSourceLevel := sourceLevelDestFilterRows(off.reportMetrics)
		require.Len(t, offSourceLevel, 1)
		require.Equal(t, SourceIDDisabled, offSourceLevel[0].SourceID)
		require.Equal(t, "", offSourceLevel[0].DestinationID)
		require.Equal(t, reportingtypes.FilteredNoDestinationStatus, offSourceLevel[0].StatusDetail.Status)
		require.Equal(t, reportingtypes.FilterEventCode, offSourceLevel[0].StatusDetail.StatusCode)
		require.EqualValues(t, 1, offSourceLevel[0].StatusDetail.Count)
		require.Equal(t, "", offSourceLevel[0].InPU)

		require.Empty(t, sourceLevelDestFilterRows(on.reportMetrics))
		require.ElementsMatch(
			t,
			withoutRows(off.reportMetrics, isSourceLevelDestFilter),
			withoutRows(on.reportMetrics, isSourceOut),
		)
	})

	t.Run("succeeded plus filtered source_out counts equal the events entering the fan-out, and both states of one source share a connection key", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDEnabled), []mockEventData{
				{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
				{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			}, nil),
			job(2, createBatchParameters(SourceIDEnabled), eventWithID("3"), optOutPayload),
			job(3, retlParams(SourceIDEnabled, unavailableDestinationID), eventWithID("4"), nil),
			job(4, createBatchParameters(SourceIDDisabled), eventWithID("5"), nil),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.ElementsMatch(t, []sourceOutView{
			succeeded(SourceIDEnabled, 3),
			filtered(SourceIDEnabled, 1),
			filtered(SourceIDDisabled, 1),
		}, viewSourceOut(rows))
		require.EqualValues(t, 5, sumCount(rows))

		enabledRows := lo.Filter(rows, func(r *reportingtypes.PUReportedMetric, _ int) bool { return r.SourceID == SourceIDEnabled })
		require.Len(t, enabledRows, 2)
		require.Equal(t, enabledRows[0].ConnectionDetails, enabledRows[1].ConnectionDetails)
	})

	t.Run("the flag takes effect on the running handle in both directions", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()

		jobsFor := func(base int64) []*jobsdb.JobT {
			return []*jobsdb.JobT{
				job(base, createBatchParameters(SourceIDEnabled), oneEvent, nil),
				job(base+1, createBatchParameters(SourceIDDisabled), oneEvent, nil),
			}
		}
		requireFlagOff := func(t *testing.T, msg *transformationMessage) {
			t.Helper()
			require.Empty(t, sourceOutRows(msg.reportMetrics))
			sourceLevel := sourceLevelDestFilterRows(msg.reportMetrics)
			require.Len(t, sourceLevel, 1)
			require.Equal(t, SourceIDDisabled, sourceLevel[0].SourceID)
			require.Equal(t, reportingtypes.FilteredNoDestinationStatus, sourceLevel[0].StatusDetail.Status)
		}

		requireFlagOff(t, runSourceOutPipeline(t, processor, jobsFor(1)))

		conf.Set("Reporting.sourceOutMetrics.enabled", true)
		on := runSourceOutPipeline(t, processor, jobsFor(3))
		require.ElementsMatch(t, []sourceOutView{
			succeeded(SourceIDEnabled, 1),
			filtered(SourceIDDisabled, 1),
		}, viewSourceOut(sourceOutRows(on.reportMetrics)))
		require.Empty(t, sourceLevelDestFilterRows(on.reportMetrics))

		conf.Set("Reporting.sourceOutMetrics.enabled", false)
		requireFlagOff(t, runSourceOutPipeline(t, processor, jobsFor(5)))
	})

	t.Run("no source_out or destination_filter row when reporting is disabled, even with the flag on", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: false})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDEnabled), oneEvent, nil),
			job(2, createBatchParameters(SourceIDDisabled), eventWithID("2"), nil),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		require.Empty(t, sourceOutRows(transMsg.reportMetrics))
		require.Empty(t, destFilterRows(transMsg.reportMetrics))
	})

	t.Run("events of the same name and type from one source aggregate into a single source_out row, split by event type", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		trackEvents := []mockEventData{
			{id: "1", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
			{id: "2", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
			{id: "3", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "track"}},
		}
		identifyEvents := []mockEventData{
			{id: "4", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "identify"}},
			{id: "5", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23", params: map[string]string{"type": "identify"}},
		}
		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDEnabled), append(trackEvents, identifyEvents...), payloadWithType),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.Len(t, rows, 2, "one row per distinct event type")
		for _, r := range rows {
			require.Equal(t, jobsdb.Succeeded.State, r.StatusDetail.Status)
		}

		byType := lo.SliceToMap(rows, func(r *reportingtypes.PUReportedMetric) (string, int64) {
			return r.StatusDetail.EventType, r.StatusDetail.Count
		})
		require.EqualValues(t, 3, byType["track"])
		require.EqualValues(t, 2, byType["identify"])
	})

	t.Run("a batch spanning two sources yields one source_out row per source", func(t *testing.T) {
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDEnabled), eventWithID("1"), nil),
			job(2, createBatchParameters(SourceIDEnabledNoUT), eventWithID("2"), nil),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.Len(t, rows, 2, "a batch spanning two sources must not collapse into one row")
		ids := lo.Map(rows, func(r *reportingtypes.PUReportedMetric, _ int) string { return r.SourceID })
		require.ElementsMatch(t, []string{SourceIDEnabled, SourceIDEnabledNoUT}, ids)
		for _, r := range rows {
			require.EqualValues(t, 1, r.StatusDetail.Count)
		}
	})

	t.Run("events dropped by tracking plan validation get no source_out row while the survivor in the same batch does", func(t *testing.T) {
		// validateEvents runs before the fan-out loop, so tracking-plan drops never reach the
		// emission site.
		processor, conf, c, transformerClients := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		dropOneKeepOne := func(_ context.Context, events []types.TransformerEvent) types.Response {
			var resp types.Response
			for _, e := range events {
				if e.Metadata.MessageID == "message-drop" {
					resp.FailedEvents = append(resp.FailedEvents, types.TransformerResponse{
						Output:     e.Message,
						Metadata:   e.Metadata,
						StatusCode: reportingtypes.FilterEventCode,
						Error:      "dropped by tracking plan",
					})
					continue
				}
				resp.Events = append(resp.Events, types.TransformerResponse{Output: e.Message, Metadata: e.Metadata})
			}
			return resp
		}
		transformerClients.WithDynamicTrackingPlanValidate(dropOneKeepOne)

		events := []mockEventData{
			{id: "drop", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
			{id: "keep", originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"},
		}
		jobs := []*jobsdb.JobT{job(1, createBatchParameters(SourceIDEnabledTp), events, nil)}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.ElementsMatch(t, []sourceOutView{succeeded(SourceIDEnabledTp, 1)}, viewSourceOut(rows))
	})

	t.Run("events dropped in preprocess by dedup or user suppression get no source_out row", func(t *testing.T) {
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = k.Index != 1
			}
			return allowed, nil
		}
		processor, conf, c, _ := newSourceOutProcessor(t, sourceOutProcessorOpts{
			enableReporting: true, enableDedup: true, dedupAllowedFn: dedupAllowedFn,
		})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)

		jobs := []*jobsdb.JobT{
			job(1, createSuppressionParameters(SourceIDEnabled), eventWithID("1"), nil),
			job(2, createBatchParameters(SourceIDEnabled), eventWithID("2"), nil),
			job(3, createBatchParameters(SourceIDEnabled), eventWithID("3"), nil),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		rows := sourceOutRows(transMsg.reportMetrics)
		require.ElementsMatch(t, []sourceOutView{succeeded(SourceIDEnabled, 1)}, viewSourceOut(rows))
	})

	t.Run("an event whose source hydration fails gets no source_out row while another source in the batch does", func(t *testing.T) {
		processor, conf, c, transformerClients := newSourceOutProcessor(t, sourceOutProcessorOpts{enableReporting: true})
		defer c.Finish()
		conf.Set("Reporting.sourceOutMetrics.enabled", true)
		transformerClients.WithDynamicSrcHydration(func(context.Context, types.SrcHydrationRequest) (types.SrcHydrationResponse, error) {
			return types.SrcHydrationResponse{}, fmt.Errorf("hydrating: %w", types.ErrPermanentTransformerFailure)
		})

		jobs := []*jobsdb.JobT{
			job(1, createBatchParameters(SourceIDHydrationTp), oneEvent, nil),
			job(2, createBatchParameters(SourceIDEnabled), eventWithID("2"), nil),
		}
		transMsg := runSourceOutPipeline(t, processor, jobs)

		require.ElementsMatch(t, []sourceOutView{succeeded(SourceIDEnabled, 1)}, viewSourceOut(sourceOutRows(transMsg.reportMetrics)))
	})
}

func TestClassifyDestinations(t *testing.T) {
	t.Run("all candidates survive", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{webhookDest(), amplitudeDest("dest-2")}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(types.SingularEventT{}, proc.getSourceDestinations(sourceID), sourceID, "")

		require.ElementsMatch(t, []string{"dest-1", "dest-2"}, availableIDs(available))
		require.Nil(t, excluded)
	})

	t.Run("an integrations object disabling one destination type excludes every destination of that type", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{
			webhookDest(),
			amplitudeDest("dest-2"),
			amplitudeDest("dest-3"),
		}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(integrationsExcludingAmplitude(), proc.getSourceDestinations(sourceID), sourceID, "")

		require.ElementsMatch(t, []string{"dest-1"}, availableIDs(available))
		require.ElementsMatch(t, []string{"dest-2", "dest-3"}, excludedIDs(excluded))
		for _, e := range excluded {
			require.Equal(t, reportingtypes.FilteredIntegrationStatus, e.reason)
			require.Equal(t, reportingtypes.FilterEventCode, e.statusCode)
		}
	})

	t.Run("a consent-denied destination is excluded with reason filtered_consent and code 298", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{consentDeniedDest(amplitudeDest("dest-1"))}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(deniedConsentEvent(), proc.getSourceDestinations(sourceID), sourceID, "")

		require.Empty(t, available)
		require.Len(t, excluded, 1)
		require.Equal(t, "dest-1", excluded[0].destination.ID)
		require.Equal(t, reportingtypes.FilteredConsentStatus, excluded[0].reason)
		require.Equal(t, reportingtypes.FilterEventCode, excluded[0].statusCode)
	})

	t.Run("a destination excluded by integrations and also consent-denied yields exactly one entry, with reason filtered_integration", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{consentDeniedDest(amplitudeDest("dest-1"))}
		proc := newClassifyTestHandle(dests)

		event := deniedConsentEvent()
		event["integrations"] = map[string]any{"Amplitude": false}

		available, excluded := proc.classifyDestinations(event, proc.getSourceDestinations(sourceID), sourceID, "")

		require.Empty(t, available)
		require.Len(t, excluded, 1)
		require.Equal(t, "dest-1", excluded[0].destination.ID)
		require.Equal(t, reportingtypes.FilteredIntegrationStatus, excluded[0].reason)
	})

	t.Run("two destinations of the same type with one consent-denied preserve backend-config order in available", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{
			amplitudeDest("dest-2"),
			consentDeniedDest(amplitudeDest("dest-1")),
			amplitudeDest("dest-3"),
		}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(deniedConsentEvent(), proc.getSourceDestinations(sourceID), sourceID, "")

		require.Equal(t, []string{"dest-2", "dest-3"}, availableIDs(available))
		require.Equal(t, []string{"dest-1"}, excludedIDs(excluded))
	})

	t.Run("specificDestID narrows the candidate set to the stamped destination and the source's other destinations appear in neither slice", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{
			webhookDest(),
			amplitudeDest("dest-2"),
			amplitudeDest("dest-3"),
		}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(types.SingularEventT{}, proc.getSourceDestinations(sourceID), sourceID, "dest-2")

		require.Equal(t, []string{"dest-2"}, availableIDs(available))
		require.Empty(t, excluded)
	})

	t.Run("specificDestID set and the stamped destination consent-denied yields empty available and exactly one excluded entry", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{
			consentDeniedDest(amplitudeDest("dest-1")),
			amplitudeDest("dest-2"),
		}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(deniedConsentEvent(), proc.getSourceDestinations(sourceID), sourceID, "dest-1")

		require.Empty(t, available)
		require.Len(t, excluded, 1)
		require.Equal(t, "dest-1", excluded[0].destination.ID)
		require.Equal(t, reportingtypes.FilteredConsentStatus, excluded[0].reason)
	})

	t.Run("specificDestID naming a disabled or unconnected destination yields empty available AND empty excluded", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{webhookDest()}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(types.SingularEventT{}, proc.getSourceDestinations(sourceID), sourceID, "dest-not-connected")

		require.Empty(t, available)
		require.Empty(t, excluded)
	})

	t.Run("specificDestID set and the stamped destination's type integration-excluded yields empty available and one filtered_integration entry", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{
			webhookDest(),
			amplitudeDest("dest-2"),
		}
		proc := newClassifyTestHandle(dests)

		available, excluded := proc.classifyDestinations(integrationsExcludingAmplitude(), proc.getSourceDestinations(sourceID), sourceID, "dest-2")

		require.Empty(t, available)
		require.Len(t, excluded, 1)
		require.Equal(t, "dest-2", excluded[0].destination.ID)
		require.Equal(t, reportingtypes.FilteredIntegrationStatus, excluded[0].reason)
	})

	t.Run("a source with no destinations yields empty available and empty excluded", func(t *testing.T) {
		sourceID := "source-1"
		proc := newClassifyTestHandle(nil)

		available, excluded := proc.classifyDestinations(types.SingularEventT{}, proc.getSourceDestinations(sourceID), sourceID, "")

		require.Empty(t, available)
		require.Empty(t, excluded)
	})

	t.Run("a disabled destination is not a candidate and appears in neither slice", func(t *testing.T) {
		sourceID := "source-1"
		disabled := amplitudeDest("dest-2")
		disabled.Enabled = false
		proc := newClassifyTestHandle([]backendconfig.DestinationT{webhookDest(), disabled})

		available, excluded := proc.classifyDestinations(types.SingularEventT{}, proc.getSourceDestinations(sourceID), sourceID, "")

		require.Equal(t, []string{"dest-1"}, availableIDs(available))
		require.Empty(t, excluded)
	})

	t.Run("a malformed integrations.All value excludes every candidate as filtered_integration", func(t *testing.T) {
		sourceID := "source-1"
		dests := []backendconfig.DestinationT{webhookDest(), amplitudeDest("dest-2")}
		proc := newClassifyTestHandle(dests)

		event := types.SingularEventT{
			"integrations": map[string]any{"All": "not-a-bool"},
		}
		available, excluded := proc.classifyDestinations(event, proc.getSourceDestinations(sourceID), sourceID, "")

		require.Empty(t, available)
		require.ElementsMatch(t, []string{"dest-1", "dest-2"}, excludedIDs(excluded))
		for _, e := range excluded {
			require.Equal(t, reportingtypes.FilteredIntegrationStatus, e.reason)
		}
	})
}

// newClassifyTestHandle builds a bare Handle wired the same way TestFilterDestinations does
// (consent_test.go:1379-1394), plus sourceIdDestinationMap so classifyDestinations can discover
// candidate destinations without a full NewHandle/backend-config subscription.
// classifyTestSourceID is the single source the classifyDestinations cases run against.
const classifyTestSourceID = "source-1"

func newClassifyTestHandle(destinations []backendconfig.DestinationT) *Handle {
	proc := &Handle{}
	proc.config.sourceIdDestinationMap = map[string][]backendconfig.DestinationT{classifyTestSourceID: destinations}
	proc.config.oneTrustConsentCategoriesMap = make(map[string][]string)
	proc.config.ketchConsentCategoriesMap = make(map[string][]string)
	proc.config.genericConsentManagementMap = make(SourceConsentMap)
	proc.config.genericConsentManagementMap[SourceID(classifyTestSourceID)] = make(DestConsentMap)
	for _, dest := range destinations {
		proc.config.oneTrustConsentCategoriesMap[dest.ID] = getOneTrustConsentCategories(&dest)
		proc.config.ketchConsentCategoriesMap[dest.ID] = getKetchConsentCategories(&dest)
		proc.config.genericConsentManagementMap[SourceID(classifyTestSourceID)][DestinationID(dest.ID)], _ = getGenericConsentManagementData(&dest)
	}
	proc.logger = logger.NOP
	return proc
}

func webhookDest() backendconfig.DestinationT {
	return backendconfig.DestinationT{
		ID:      "dest-1",
		Name:    "dest-1",
		Enabled: true,
		DestinationDefinition: backendconfig.DestinationDefinitionT{
			ID:          "webhook-def",
			Name:        "WEBHOOK",
			DisplayName: "Webhook",
		},
	}
}

func amplitudeDest(id string) backendconfig.DestinationT {
	return backendconfig.DestinationT{
		ID:      id,
		Name:    id,
		Enabled: true,
		DestinationDefinition: backendconfig.DestinationDefinitionT{
			ID:          "amplitude-def",
			Name:        "AM",
			DisplayName: "Amplitude",
		},
	}
}

// consentDeniedDest returns a destination whose oneTrustCookieCategories will exclude it once the
// event denies "cat-1" (same shape as consent_test.go's TestFilterDestinations fixtures).
func consentDeniedDest(base backendconfig.DestinationT) backendconfig.DestinationT {
	base.Config = map[string]any{
		"oneTrustCookieCategories": []any{
			map[string]any{"oneTrustCookieCategory": "cat-1"},
		},
	}
	return base
}

func deniedConsentEvent() types.SingularEventT {
	return types.SingularEventT{
		"context": map[string]any{
			"consentManagement": map[string]any{
				"deniedConsentIds": []any{"cat-1"},
			},
		},
	}
}

// integrationsExcludingAmplitude builds an `integrations` object opting out of the Amplitude
// destination type, keyed by DisplayName — FilterClientIntegrations ranges over destNameIDMap
// keyed by DisplayName (processor.go:1005, integrations.go:52).
func integrationsExcludingAmplitude() types.SingularEventT {
	return types.SingularEventT{
		"integrations": map[string]any{
			"Amplitude": false,
		},
	}
}

func excludedIDs(excluded []excludedDestination) []string {
	return lo.Map(excluded, func(e excludedDestination, _ int) string {
		return e.destination.ID
	})
}

func availableIDs(available []backendconfig.DestinationT) []string {
	return lo.Map(available, func(d backendconfig.DestinationT, _ int) string {
		return d.ID
	})
}

func TestEventSchemasV2DisabledSourceIDs(t *testing.T) {
	initProcessor()

	job := func(jobID int64, sourceID, messageID string) *jobsdb.JobT {
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{{id: messageID, originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}},
				createMessagePayloadWithoutSources,
			),
			EventCount:  1,
			Parameters:  createBatchParameters(sourceID),
			WorkspaceId: sampleWorkspaceID,
		}
	}

	run := func(t *testing.T, disabledSourceIDs []string, jobs []*jobsdb.JobT) (schemaJobs []*jobsdb.JobT) {
		t.Helper()
		c := &testContext{}
		c.Setup(t)
		defer c.Finish()
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		conf := config.New()
		for _, sourceID := range disabledSourceIDs {
			conf.Set("EventSchemas2."+sourceID+".enabled", false)
		}
		processor := NewHandle(conf, transformer.NewSimpleClients())
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(false)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)
		processor.config.eventSchemaV2Enabled = true
		Setup(processor, c, false, false, t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		c.mockEventSchemasDB.EXPECT().
			WithStoreSafeTx(gomock.Any(), gomock.Any()).AnyTimes().
			Do(func(ctx context.Context, f func(jobsdb.StoreSafeTx) error) {
				_ = f(jobsdb.EmptyStoreSafeTx())
			}).Return(nil)
		c.mockEventSchemasDB.EXPECT().
			StoreInTx(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
			Do(func(_ context.Context, _ jobsdb.StoreSafeTx, jobs []*jobsdb.JobT) {
				schemaJobs = append(schemaJobs, jobs...)
			})

		srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
		require.NoError(t, err)
		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)
		_, err = processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)
		return schemaJobs
	}

	t.Run("no disabled sources", func(t *testing.T) {
		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "1"), job(2, SourceIDEnabledNoUT, "2")}
		schemaJobs := run(t, nil, jobs)
		require.ElementsMatch(t, []uuid.UUID{jobs[0].UUID, jobs[1].UUID}, lo.Map(schemaJobs, func(j *jobsdb.JobT, _ int) uuid.UUID { return j.UUID }))
	})

	t.Run("one disabled source", func(t *testing.T) {
		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "1"), job(2, SourceIDEnabledNoUT, "2")}
		schemaJobs := run(t, []string{SourceIDEnabledNoUT}, jobs)
		require.Len(t, schemaJobs, 1)
		require.Equal(t, jobs[0].UUID, schemaJobs[0].UUID)
	})

	t.Run("all sources disabled", func(t *testing.T) {
		jobs := []*jobsdb.JobT{job(1, SourceIDEnabled, "1"), job(2, SourceIDEnabledNoUT, "2")}
		schemaJobs := run(t, []string{SourceIDEnabled, SourceIDEnabledNoUT}, jobs)
		require.Empty(t, schemaJobs)
	})
}

// TestTrackedUsersExcludeDroppedJobs verifies that only the gateway jobs that survive the
// preprocess drop gates (user suppression, bot drop, event blocking, dedup) are handed to the
// tracked users reporter, so dropped traffic never counts towards MTU.
func TestTrackedUsersExcludeDroppedJobs(t *testing.T) {
	params := func(sourceID, extra string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q%s}`, sourceID, extra)
	}
	job := func(jobID int64, params []byte, events []mockEventData) *jobsdb.JobT {
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				events,
				createMessagePayloadWithoutSources,
			),
			EventCount:  len(events),
			Parameters:  params,
			WorkspaceId: sampleWorkspaceID,
		}
	}
	event := func(id string) mockEventData {
		return mockEventData{id: id, originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}
	}

	newProcessor := func(t *testing.T, dedupAllowedFn func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error)) (*Handle, *testContext) {
		t.Helper()
		c := &testContext{}
		c.Setup(t)
		c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

		isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
		require.NoError(t, err)

		processor := NewHandle(config.New(), transformer.NewSimpleClients())
		processor.isolationStrategy = isolationStrategy
		processor.config.archivalEnabled = config.SingleValueLoader(false)
		processor.config.enableConcurrentStore = config.SingleValueLoader(false)

		enableDedup := dedupAllowedFn != nil
		Setup(processor, c, enableDedup, false, t)
		processor.trackedUsersReporter = c.mockTrackedUsersReporter

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

		if enableDedup {
			processor.dedup = c.MockDedup
			c.MockDedup.EXPECT().Allowed(gomock.Any()).DoAndReturn(dedupAllowedFn).AnyTimes()
		}
		return processor, c
	}

	reportedJobIDs := func(t *testing.T, processor *Handle, c *testContext, jobs []*jobsdb.JobT) []int64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcHydrationMsg, err := processor.preprocessStage("", subJob{ctx: ctx, subJobs: jobs}, 0)
		require.NoError(t, err)
		preTransMsg, err := processor.srcHydrationStage("", srcHydrationMsg)
		require.NoError(t, err)
		_, err = processor.pretransformStage("", preTransMsg)
		require.NoError(t, err)

		require.Len(t, c.mockTrackedUsersReporter.generateCalls, 1)
		return lo.Map(c.mockTrackedUsersReporter.generateCalls[0].jobs, func(j *jobsdb.JobT, _ int) int64 { return j.JobID })
	}

	t.Run("should not report suppressed, dropped bot and blocked jobs", func(t *testing.T) {
		processor, c := newProcessor(t, nil)
		defer c.Finish()

		jobs := []*jobsdb.JobT{
			job(1, params(SourceIDEnabled, ""), []mockEventData{event("1")}),
			job(2, params(SourceIDEnabled, `,"is_user_suppressed":true`), []mockEventData{event("2")}),
			job(3, params(SourceIDEnabled, `,"is_bot":true,"bot_action":"drop"`), []mockEventData{event("3")}),
			job(4, params(SourceIDEnabled, `,"is_bot":true,"bot_action":"flag"`), []mockEventData{event("4")}),
			job(5, params(SourceIDEnabled, `,"is_event_blocked":true`), []mockEventData{event("5")}),
		}
		require.Equal(t, []int64{1, 4}, reportedJobIDs(t, processor, c, jobs))
	})

	t.Run("should not report jobs whose every event is a duplicate", func(t *testing.T) {
		// dedup keys are indexed per event in batch order: job 1 has indexes 0 and 1, job 2 has
		// index 2 and job 3 has index 3. Deny index 1 and 2 so job 1 keeps one event and job 2
		// loses its only event.
		dedupAllowedFn := func(keys ...dedup.BatchKey) (map[dedup.BatchKey]bool, error) {
			allowed := make(map[dedup.BatchKey]bool, len(keys))
			for _, k := range keys {
				allowed[k] = k.Index != 1 && k.Index != 2
			}
			return allowed, nil
		}
		processor, c := newProcessor(t, dedupAllowedFn)
		defer c.Finish()

		jobs := []*jobsdb.JobT{
			job(1, params(SourceIDEnabled, ""), []mockEventData{event("1"), event("2")}),
			job(2, params(SourceIDEnabled, ""), []mockEventData{event("3")}),
			job(3, params(SourceIDEnabled, ""), []mockEventData{event("4")}),
		}
		require.Equal(t, []int64{1, 3}, reportedJobIDs(t, processor, c, jobs))
	})
}

func TestEventPickupLag(t *testing.T) {
	const replaySourceID = "replay-source"
	job := func(jobID int64, sourceID string) *jobsdb.JobT {
		return &jobsdb.JobT{
			UUID:      uuid.New(),
			JobID:     jobID,
			CreatedAt: time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			ExpireAt:  time.Date(2020, 0o4, 28, 23, 26, 0o0, 0o0, time.UTC),
			CustomVal: gatewayCustomVal[0],
			EventPayload: createBatchPayload(
				WriteKeyEnabled,
				"2001-01-02T02:23:45.000Z",
				[]mockEventData{{id: fmt.Sprint(jobID), originalTimestamp: "2000-01-02T01:23:45", sentAt: "2000-01-02 01:23"}},
				createMessagePayloadWithoutSources,
			),
			EventCount:  1,
			Parameters:  createBatchParameters(sourceID),
			WorkspaceId: sampleWorkspaceID,
		}
	}

	c := &testContext{}
	c.Setup(t)
	defer c.Finish()
	c.mockGatewayJobsDB.EXPECT().DeleteExecuting().Times(1) // crash recovery check

	isolationStrategy, err := isolation.GetStrategy(isolation.ModeNone)
	require.NoError(t, err)
	statsStore, err := memstats.New()
	require.NoError(t, err)

	processor := NewHandle(config.New(), transformer.NewSimpleClients())
	processor.statsFactory = statsStore
	processor.isolationStrategy = isolationStrategy
	processor.config.archivalEnabled = config.SingleValueLoader(false)
	processor.config.enableConcurrentStore = config.SingleValueLoader(false)
	Setup(processor, c, false, false, t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, processor.config.asyncInit.WaitContext(ctx))

	processor.config.configSubscriberLock.Lock()
	replaySource := processor.config.sourceIdSourceMap[SourceIDEnabled]
	replaySource.ID = replaySourceID
	replaySource.OriginalID = SourceIDEnabled
	processor.config.sourceIdSourceMap[replaySourceID] = replaySource
	processor.config.configSubscriberLock.Unlock()

	_, err = processor.preprocessStage("", subJob{ctx: ctx, subJobs: []*jobsdb.JobT{job(1, SourceIDEnabled), job(2, replaySourceID)}}, 0)
	require.NoError(t, err)

	lags := statsStore.GetByName("processor.event_pickup_lag_seconds")
	require.Len(t, lags, 1, "pickup lag is recorded for the normal source only")
	require.Equal(t, stats.Tags{"sourceId": SourceIDEnabled, "workspaceId": sampleWorkspaceID}, lags[0].Tags)
	require.Len(t, lags[0].Durations, 1)
}
