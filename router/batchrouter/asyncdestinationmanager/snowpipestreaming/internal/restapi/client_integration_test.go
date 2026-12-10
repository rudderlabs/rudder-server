package restapi

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/testhelper"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// tokenCounter counts the scoped-token exchanges.
type tokenCounter struct{ exchanges atomic.Int64 }

func (c *tokenCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path == "/oauth/token" {
		c.exchanges.Add(1)
	}
	return http.DefaultTransport.RoundTrip(req)
}

// TestClientIntegration checks token handling against a real Snowflake account: an expiring token is exchanged
// again, and a token Snowflake rejects is refreshed and the call retried.
func TestClientIntegration(t *testing.T) {
	if _, exists := os.LookupEnv(testhelper.TestKeyPairUnencrypted); !exists {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", testhelper.TestKeyPairUnencrypted)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), testhelper.TestKeyPairUnencrypted)
	}
	creds, err := testhelper.GetSnowpipeTestCredentials(testhelper.TestKeyPairUnencrypted)
	require.NoError(t, err)
	key, err := ParsePrivateKey(whutils.FormatPemContent(creds.PrivateKey), "")
	require.NoError(t, err)
	tokens := &tokenCounter{}
	c, err := New(Config{Account: creds.Account, User: creds.User, Role: creds.Role, PrivateKey: key},
		WithHTTPClient(&http.Client{Transport: tokens, Timeout: time.Minute}))
	require.NoError(t, err)

	// A pipe that doesn't exist: an authenticated call gets a typed "does not exist" error, never a 401.
	pipe := DefaultPipe(creds.Database, "HP_IT_NO_SUCH_SCHEMA_"+strings.ToUpper(testhelper.RandSchema()), "NO_SUCH_TABLE")
	requireAuthenticated := func(t *testing.T) {
		t.Helper()
		_, err := c.BulkChannelStatus(context.Background(), pipe, []string{"ch"})
		apiErr, ok := errors.AsType[*APIError](err)
		require.True(t, ok, "%v", err)
		require.NotEqual(t, http.StatusUnauthorized, apiErr.StatusCode, "%v", err)
		require.Contains(t, []string{CodeSchemaDoesNotExist, CodePipeDoesNotExist, CodeTableDoesNotExist}, apiErr.Code, "%v", err)
	}

	requireAuthenticated(t)
	require.EqualValues(t, 1, tokens.exchanges.Load())

	t.Run("a token about to expire is exchanged again", func(t *testing.T) {
		c.tokens.mu.Lock()
		c.tokens.expiresAt = time.Now() // within the refresh margin, as after almost an hour
		c.tokens.mu.Unlock()
		requireAuthenticated(t)
		require.EqualValues(t, 2, tokens.exchanges.Load())
	})

	t.Run("a token Snowflake rejects is refreshed and the call retried", func(t *testing.T) {
		c.tokens.mu.Lock()
		c.tokens.token, c.tokens.expiresAt = "not-a-valid-token", time.Now().Add(time.Hour)
		c.tokens.mu.Unlock()
		requireAuthenticated(t)
		require.EqualValues(t, 3, tokens.exchanges.Load())
	})
}
