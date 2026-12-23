package testconfig_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

func TestCheckServiceAccountKey(t *testing.T) {
	dest := testconfig.Dest{Type: "BQ", WorkspaceID: "ws", ID: "dest"}
	attacker := []byte(`{"type":"service_account","token_uri":"https://attacker.example/token"}`)
	newConf := func(kv ...string) *config.Config {
		conf := config.New()
		for i := 0; i < len(kv); i += 2 {
			conf.Set(kv[i], kv[i+1])
		}
		return conf
	}

	t.Run("refuses a key that isn't a service account key, in any mode", func(t *testing.T) {
		err := testconfig.CheckServiceAccountKey(config.New(), stats.NOP, dest, []byte(`{"type":"authorized_user"}`))
		require.ErrorContains(t, err, `unsupported credential type "authorized_user"`)
		require.NotErrorIs(t, err, testconfig.ErrBlocked)
	})

	t.Run("accepts Google's token endpoints in block mode", func(t *testing.T) {
		key := []byte(`{"type":"service_account","token_uri":"https://oauth2.googleapis.com/token"}`)
		require.NoError(t, testconfig.CheckServiceAccountKey(newConf("Google.tokenURIMode", "block"), stats.NOP, dest, key))
	})

	t.Run("blocks another token_uri with its own error", func(t *testing.T) {
		err := testconfig.CheckServiceAccountKey(newConf("Google.tokenURIMode", "block"), stats.NOP, dest, attacker)
		require.ErrorIs(t, err, testconfig.ErrTokenURI)
		require.ErrorIs(t, err, testconfig.ErrBlocked, "callers that abort on ErrBlocked abort on it too")
		require.NotContains(t, err.Error(), "test-only")
		require.NotContains(t, err.Error(), "attacker")
	})

	t.Run("report mode counts and accepts", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		require.NoError(t, testconfig.CheckServiceAccountKey(newConf("Google.tokenURIMode", "report"), statsStore, dest, attacker))
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "BQ", "workspaceId": "ws", "destinationId": "dest", "field": "credentials.token_uri", "blocked": "false",
		}).LastValue())
	})

	t.Run("mode keys", func(t *testing.T) {
		for name, tc := range map[string]struct {
			conf    *config.Config
			blocked bool
		}{
			"off by default":                       {config.New(), false},
			"falls back to FileManager":            {newConf("FileManager.testConfigMode", "block"), true},
			"own key overrides FileManager":        {newConf("FileManager.testConfigMode", "block", "Google.tokenURIMode", "off"), false},
			"destination type overrides own key":   {newConf("Google.tokenURIMode", "block", "Google.BQ.tokenURIMode", "off"), false},
			"destination type alone":               {newConf("Google.BQ.tokenURIMode", "block"), true},
			"other destination type doesn't apply": {newConf("Google.GOOGLESHEETS.tokenURIMode", "block"), false},
		} {
			t.Run(name, func(t *testing.T) {
				err := testconfig.CheckServiceAccountKey(tc.conf, stats.NOP, dest, attacker)
				if tc.blocked {
					require.ErrorIs(t, err, testconfig.ErrTokenURI)
				} else {
					require.NoError(t, err)
				}
			})
		}
	})
}
