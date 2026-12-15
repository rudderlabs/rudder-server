package restapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/testhelper"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type tokenCounter struct{ exchanges atomic.Int64 }

func (c *tokenCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path == "/oauth/token" {
		c.exchanges.Add(1)
	}
	return http.DefaultTransport.RoundTrip(req)
}

func TestClientIntegration(t *testing.T) {
	testhelper.SkipWithoutCredentials(t, testhelper.TestKeyPairUnencrypted)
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

	for _, tc := range []struct {
		name      string
		prepare   func(ts *tokenSource)
		exchanges int64 // in total, so far
	}{
		{name: "the first call exchanges a token", prepare: func(*tokenSource) {}, exchanges: 1},
		{name: "a token about to expire is exchanged again", prepare: func(ts *tokenSource) {
			ts.expiresAt = time.Now() // within the refresh margin, as after almost an hour
		}, exchanges: 2},
		{name: "a token Snowflake rejects is refreshed and the call retried", prepare: func(ts *tokenSource) {
			ts.token, ts.expiresAt = "not-a-valid-token", time.Now().Add(time.Hour)
		}, exchanges: 3},
	} {
		t.Run(tc.name, func(t *testing.T) { // in order: each case builds on the client's state from the last
			c.tokens.mu.Lock()
			tc.prepare(c.tokens)
			c.tokens.mu.Unlock()
			requireAuthenticated(t)
			require.EqualValues(t, tc.exchanges, tokens.exchanges.Load())
		})
	}
}
