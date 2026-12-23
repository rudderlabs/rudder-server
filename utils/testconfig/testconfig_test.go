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
		conf.Set("FileManager.testConfigMode", mode)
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

	t.Run("empty, blank and non-string values are accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"endPoint": ""}
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", cfg))
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", map[string]any{"endpoint": nil}))
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", map[string]any{"endpoint": true}))
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", map[string]any{"endpoint": []any{"x"}}))
		require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, "S3", map[string]any{"endpoint": "  "}))
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("path style and disableSSL without an endpoint are accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		cfg := map[string]any{"s3ForcePathStyle": true, "forcePathStyle": true, "disableSSL": true}
		for _, provider := range []string{"S3", "S3_DATALAKE", "AZURE_BLOB", "GCS"} {
			require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), statsStore, dest, provider, cfg), provider)
		}
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("providers with real endpoint fields are accepted", func(t *testing.T) {
		cfg := map[string]any{"endPoint": "minio:9000", "useSSL": false, "forcePathStyle": true}
		for _, provider := range []string{"MINIO", "DIGITAL_OCEAN_SPACES", "ALIBABA_OSS"} {
			require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), stats.NOP, dest, provider, cfg), provider)
		}
	})

	t.Run("GCS token_uri", func(t *testing.T) {
		tokenConf := func(mode string) *config.Config {
			conf := config.New()
			conf.Set("Google.tokenURIMode", mode)
			return conf
		}
		for name, tc := range map[string]struct {
			credentials any
			blocked     bool
		}{
			"current Google endpoint":      {`{"token_uri":"https://oauth2.googleapis.com/token"}`, false},
			"legacy Google endpoint":       {`{"token_uri":"https://accounts.google.com/o/oauth2/token"}`, false},
			"not set":                      {`{"type":"service_account"}`, false},
			"no credentials":               {nil, false},
			"malformed, refused by client": {`{`, false},
			"other host":                   {`{"token_uri":"https://attacker.example/token"}`, true},
			"plain http":                   {`{"token_uri":"http://oauth2.googleapis.com/token"}`, true},
			"Google host as a prefix":      {`{"token_uri":"https://oauth2.googleapis.com.attacker.example/token"}`, true},
			"Google host as userinfo":      {`{"token_uri":"https://oauth2.googleapis.com@attacker.example/token"}`, true},
			"other path on a Google host":  {`{"token_uri":"https://accounts.google.com/redirect"}`, true},
			"differently-cased key":        {`{"TOKEN_URI":"https://attacker.example/token"}`, true},
			"duplicate key, last one wins": {`{"token_uri":"https://oauth2.googleapis.com/token","token_uri":"https://attacker.example/token"}`, true},
		} {
			t.Run(name, func(t *testing.T) {
				cfg := map[string]any{"bucketName": "b", "credentials": tc.credentials}
				require.NoError(t, testconfig.CheckObjectStorage(config.New(), stats.NOP, dest, "GCS", cfg), "off by default")
				require.NoError(t, testconfig.CheckObjectStorage(newConf("block"), stats.NOP, dest, "GCS", cfg), "FileManager mode doesn't apply")
				require.NoError(t, testconfig.CheckObjectStorage(tokenConf("report"), stats.NOP, dest, "GCS", cfg))

				err := testconfig.CheckObjectStorage(tokenConf("block"), stats.NOP, dest, "GCS", cfg)
				if tc.blocked {
					require.ErrorIs(t, err, testconfig.ErrBlocked)
					require.NotContains(t, err.Error(), "attacker")
				} else {
					require.NoError(t, err)
				}
			})
		}

		cfg := map[string]any{"bucketName": "b", "credentials": `{"token_uri":"https://attacker.example/token"}`}
		require.NoError(t, testconfig.CheckObjectStorage(tokenConf("block"), stats.NOP, dest, "S3", cfg), "only GCS uses the key")
	})

	t.Run("provider setting overrides the global one", func(t *testing.T) {
		cfg := map[string]any{"endpoint": "http://localhost:9000"}

		conf := newConf("block")
		conf.Set("FileManager.S3.testConfigMode", "off")
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3", cfg))
		require.ErrorIs(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "GCS", cfg), testconfig.ErrBlocked)

		conf = config.New()
		conf.Set("FileManager.S3.testConfigMode", "block")
		require.ErrorIs(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3", cfg), testconfig.ErrBlocked)
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "GCS", cfg))
	})

	t.Run("S3_DATALAKE uses the S3 mode keys", func(t *testing.T) {
		cfg := map[string]any{"endpoint": "http://localhost:9000"}

		conf := config.New()
		conf.Set("FileManager.S3.testConfigMode", "block")
		require.ErrorIs(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3_DATALAKE", cfg), testconfig.ErrBlocked)

		conf = config.New()
		conf.Set("FileManager.S3_DATALAKE.testConfigMode", "block")
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3_DATALAKE", cfg))

		conf = newConf("block")
		conf.Set("FileManager.S3.testConfigMode", "off")
		require.NoError(t, testconfig.CheckObjectStorage(conf, stats.NOP, dest, "S3_DATALAKE", cfg))
	})

	t.Run("the mode is keyed by the provider, not the destination type", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.S3.testConfigMode", "block")
		cfg := map[string]any{"endpoint": "http://localhost:9000"}
		whDest := testconfig.Dest{Type: "REDSHIFT", WorkspaceID: "ws"}
		require.ErrorIs(t, testconfig.CheckObjectStorage(conf, stats.NOP, whDest, "S3", cfg), testconfig.ErrBlocked)
	})

	t.Run("Router keys do not enable object storage checks", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		conf := config.New()
		conf.Set("Router.testConfigMode", "block")
		conf.Set("Router.S3.testConfigMode", "block")
		cfg := map[string]any{"endpoint": "http://localhost:9000"}
		require.NoError(t, testconfig.CheckObjectStorage(conf, statsStore, dest, "S3", cfg))
		require.Empty(t, statsStore.GetAll())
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

	t.Run("destination type setting overrides the global one", func(t *testing.T) {
		cfg := map[string]any{"testConfig": map[string]any{"endpoint": "localhost:8085"}}

		offForType := config.New()
		offForType.Set("Router.testConfigMode", "block")
		offForType.Set("Router.GOOGLEPUBSUB.testConfigMode", "off")
		require.NoError(t, testconfig.CheckField(offForType, stats.NOP, dest, cfg, testconfig.TestConfigField))
		other := testconfig.Dest{Type: "GOOGLESHEETS", WorkspaceID: "ws", ID: "dest"}
		require.ErrorIs(t, testconfig.CheckField(offForType, stats.NOP, other, cfg, testconfig.TestConfigField), testconfig.ErrBlocked)

		blockForType := config.New()
		blockForType.Set("Router.testConfigMode", "off")
		blockForType.Set("Router.GOOGLEPUBSUB.testConfigMode", "block")
		require.ErrorIs(t, testconfig.CheckField(blockForType, stats.NOP, dest, cfg, testconfig.TestConfigField), testconfig.ErrBlocked)
		require.NoError(t, testconfig.CheckField(blockForType, stats.NOP, other, cfg, testconfig.TestConfigField))
	})

	t.Run("absent, empty or without an endpoint is accepted", func(t *testing.T) {
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"projectId": "p"}, testconfig.TestConfigField))
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"testConfig": map[string]any{}}, testconfig.TestConfigField))
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"testConfig": map[string]any{"endpoint": ""}}, testconfig.TestConfigField))
		require.NoError(t, testconfig.CheckField(conf, stats.NOP, dest, map[string]any{"testConfig": map[string]any{"accessToken": "x"}}, testconfig.TestConfigField))
	})
}
