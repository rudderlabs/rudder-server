package testconfig_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

func TestCheckObjectStorage(t *testing.T) {
	dest := testconfig.Dest{Type: "S3", WorkspaceID: "ws", ID: "dest"}

	newConf := func(mode string) *config.Config {
		conf := config.New()
		conf.Set("Router.testConfigMode", mode)
		return conf
	}

	t.Run("off by default: not counted and accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"endPoint": "http://localhost:9000"}
		require.NoError(t, testconfig.CheckObjectStorage(config.New(), statsStore, dest, "S3", cfg))
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("unknown mode behaves like off", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"endPoint": "http://localhost:9000"}
		require.NoError(t, testconfig.CheckObjectStorage(newConf("bogus"), statsStore, dest, "S3", cfg))
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("report: counted and accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"endPoint": "http://localhost:9000"}
		require.NoError(t, testconfig.CheckObjectStorage(newConf("report"), statsStore, dest, "S3", cfg))
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "S3", "workspaceId": "ws", "destinationId": "dest", "field": "endpoint", "blocked": "false",
		}).LastValue())
	})

	for _, tc := range []struct {
		name  string
		key   string
		value any
		field string
	}{
		{"endpoint", "endpoint", "http://localhost:9000", "endpoint"},
		{"endPoint", "endPoint", "http://localhost:9000", "endpoint"},
		{"mixed case", "EndPoint", "http://localhost:9000", "endpoint"},
		{"s3ForcePathStyle", "s3ForcePathStyle", true, "s3ForcePathStyle"},
		{"forcePathStyle", "forcePathStyle", true, "forcePathStyle"},
		{"disableSSL", "DISABLESSL", true, "disableSSL"},
	} {
		for _, provider := range []string{"S3", "S3_DATALAKE", "AZURE_BLOB", "GCS"} {
			t.Run(tc.name+" "+provider, func(t *testing.T) {
				statsStore, err := memstats.New()
				require.NoError(t, err)
				err = testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, provider, map[string]any{"bucketName": "b", tc.key: tc.value})
				require.ErrorIs(t, err, testconfig.ErrBlocked)
				require.ErrorContains(t, err, tc.field)

				metric := statsStore.Get(testconfig.MetricName, stats.Tags{"destType": "S3", "workspaceId": "ws", "destinationId": "dest", "field": tc.field, "blocked": "true"})
				require.NotNil(t, metric)
				require.EqualValues(t, 1, metric.LastValue())
			})
		}
	}

	t.Run("empty and false values are accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"endPoint": "", "s3ForcePathStyle": false, "forcePathStyle": "false", "disableSSL": nil}
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", cfg))
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("providers with real endpoint fields are accepted", func(t *testing.T) {
		cfg := map[string]any{"endPoint": "minio:9000", "useSSL": false, "forcePathStyle": true}
		for _, provider := range []string{"MINIO", "DIGITAL_OCEAN_SPACES", "ALIBABA_OSS"} {
			require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), stats.NOP, dest, provider, cfg), provider)
		}
	})

	t.Run("destination type setting overrides the global one", func(t *testing.T) {
		conf := newConf("block")
		conf.Set("Router.S3.testConfigMode", "off")
		cfg := map[string]any{"endpoint": "http://localhost:9000"}
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3", cfg))

		conf = config.New()
		conf.Set("Router.S3_DATALAKE.testConfigMode", "block")
		dest := testconfig.Dest{Type: "S3_DATALAKE", WorkspaceID: "ws"}
		require.ErrorIs(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3", cfg), testconfig.ErrBlocked)
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, testconfig.Dest{Type: "S3"}, "S3", cfg))
	})
}

func TestCheckField(t *testing.T) {
	dest := testconfig.Dest{Type: "GOOGLEPUBSUB", WorkspaceID: "ws", ID: "dest"}
	conf := config.New()
	conf.Set("Router.GOOGLEPUBSUB.testConfigMode", "block")

	t.Run("off by default: not counted and accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"testConfig": map[string]any{"endpoint": "localhost:8085"}}
		require.NoError(t, testconfig.CheckField(config.New(), statsStore, dest, cfg, testconfig.TestConfigField))
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("report: counted and accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		reportConf := config.New()
		reportConf.Set("Router.testConfigMode", "report")
		cfg := map[string]any{"testConfig": map[string]any{"endpoint": "localhost:8085"}}
		require.NoError(t, testconfig.CheckField(reportConf, statsStore, dest, cfg, testconfig.TestConfigField))
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "GOOGLEPUBSUB", "workspaceId": "ws", "destinationId": "dest", "field": "testConfig", "blocked": "false",
		}).LastValue())
	})

	t.Run("block: refused and counted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"TestConfig": map[string]any{"endpoint": "localhost:8085", "accessToken": "secret"}}
		err = testconfig.CheckField(conf, statsStore, dest, cfg, testconfig.TestConfigField)
		require.ErrorIs(t, err, testconfig.ErrBlocked)
		require.ErrorContains(t, err, "testConfig")
		require.NotContains(t, err.Error(), "secret")
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "GOOGLEPUBSUB", "workspaceId": "ws", "destinationId": "dest", "field": "testConfig", "blocked": "true",
		}).LastValue())
	})

	t.Run("absent or empty is accepted", func(t *testing.T) {
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"projectId": "p"}, testconfig.TestConfigField))
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"testConfig": map[string]any{}}, testconfig.TestConfigField))
	})
}
