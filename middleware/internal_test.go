package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/middleware"
)

func TestParseTokens(t *testing.T) {
	require.Empty(t, middleware.ParseTokens(""))
	require.Empty(t, middleware.ParseTokens(" , ,\n"), "blanks must never become an accepted token")
	require.Equal(t, []string{"a"}, middleware.ParseTokens("a\n"))
	require.Equal(t, []string{"old", "new"}, middleware.ParseTokens("old, new,"))
}

func TestRequireToken(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	serve := func(h http.Handler, authHeader string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/process", nil)
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		resp := httptest.NewRecorder()
		h.ServeHTTP(resp, req)
		return resp.Code
	}

	t.Run("no token configured but enforced rejects every request", func(t *testing.T) {
		h := middleware.RequireToken(nil, config.SingleValueLoader(true), logger.NOP)(ok)
		for _, authHeader := range []string{"", "Bearer ", "Bearer other"} {
			require.Equal(t, http.StatusUnauthorized, serve(h, authHeader))
		}
	})

	t.Run("rotation never rejects a client", func(t *testing.T) {
		for _, step := range []struct{ accepted, sent string }{
			{"old", "old"},
			{"old, new", "old"},
			{"old, new", "new"},
			{"new", "new"},
		} {
			h := middleware.RequireToken(middleware.ParseTokens(step.accepted), config.SingleValueLoader(true), logger.NOP)(ok)
			require.Equal(t, http.StatusOK, serve(h, "Bearer "+step.sent), step)
		}
		h := middleware.RequireToken(middleware.ParseTokens("new"), config.SingleValueLoader(true), logger.NOP)(ok)
		require.Equal(t, http.StatusUnauthorized, serve(h, "Bearer old"), "the dropped token is rejected")
	})

	t.Run("the list itself is not a token", func(t *testing.T) {
		h := middleware.RequireToken([]string{"old", "new"}, config.SingleValueLoader(true), logger.NOP)(ok)
		require.Equal(t, http.StatusUnauthorized, serve(h, "Bearer old,new"))
	})

	t.Run("enforcement follows the reloadable setting", func(t *testing.T) {
		c := config.New()
		enforce := c.GetReloadableBoolVar(false, "Warehouse.apiTokenEnforce")
		h := middleware.RequireToken([]string{"secret"}, enforce, logger.NOP)(ok)

		require.Equal(t, http.StatusOK, serve(h, ""))
		c.Set("Warehouse.apiTokenEnforce", true)
		require.Equal(t, http.StatusUnauthorized, serve(h, ""))
		require.Equal(t, http.StatusOK, serve(h, "Bearer secret"))
		c.Set("Warehouse.apiTokenEnforce", false)
		require.Equal(t, http.StatusOK, serve(h, "Bearer other"))
	})
}
