package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
)

// RejectOrigin refuses every request that carries an Origin header with 403 Forbidden, for routes only servers call.
//
// A browser sets Origin on every cross-origin request, simple or preflighted, and a page cannot remove it (with strict
// privacy settings its value is the literal "null"). Server-to-server callers, such as Go's HTTP client, send none.
// The header is tested for presence, not for a non-empty value, so an empty one is refused as well. The refusal is not
// logged: a page could use it to flood the logs.
func RejectOrigin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Origin")) > 0 {
			http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ParseTokens splits a comma-separated list of accepted tokens, dropping whitespace and blanks.
// Accepting the old and the new token while clients switch over lets a token be rotated without rejections.
func ParseTokens(value string) []string {
	return lo.FilterMap(strings.Split(value, ","), func(token string, _ int) (string, bool) {
		token = strings.TrimSpace(token)
		return token, token != ""
	})
}

// RequireToken returns middleware for internal routes that checks for "Authorization: Bearer <token>",
// where the token is any of the given ones. Mismatches are rejected only while enforce is on, so callers can be
// rolled out before enforcement. Enforcing without tokens rejects every request rather than leaving the route open.
func RequireToken(tokens []string, enforce config.ValueLoader[bool], log logger.Logger) func(http.Handler) http.Handler {
	accepted := lo.Map(tokens, func(token string, _ int) []byte { return []byte("Bearer " + token) })
	missingTokenLog := &rate.Sometimes{Interval: time.Minute}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if enforce.Load() && !matchesAny([]byte(r.Header.Get("Authorization")), accepted) {
				if len(accepted) == 0 {
					missingTokenLog.Do(func() {
						log.Errorn("rejecting requests: the internal API token is enforced but RS_INTERNAL_API_TOKENS is not set")
					})
				}
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// matchesAny compares against every accepted value, so timing doesn't reveal which one matched.
func matchesAny(got []byte, accepted [][]byte) bool {
	matched := 0
	for _, want := range accepted {
		matched |= subtle.ConstantTimeCompare(got, want)
	}
	return matched == 1
}
