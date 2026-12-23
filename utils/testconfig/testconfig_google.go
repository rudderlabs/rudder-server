package testconfig

import (
	"encoding/json"
	"errors"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/stats"
)

// ErrTokenURI is returned for a service account key whose token_uri isn't one of Google's, in block mode. It is an
// ErrBlocked, so callers that abort on ErrBlocked abort on it too.
var ErrTokenURI error = blockedError("service account key token_uri is not a Google token endpoint")

type blockedError string

func (e blockedError) Error() string      { return string(e) }
func (blockedError) Is(target error) bool { return target == ErrBlocked }

// tokenURIField is reported for Google service account keys that send the token exchange to another host.
const tokenURIField = "credentials.token_uri"

// googleTokenURIs are the token endpoints found in keys issued by Google, current and legacy.
var googleTokenURIs = map[string]struct{}{
	"https://oauth2.googleapis.com/token":        {},
	"https://oauth2.mtls.googleapis.com/token":   {},
	"https://accounts.google.com/o/oauth2/token": {},
	"https://www.googleapis.com/oauth2/v3/token": {},
	"https://www.googleapis.com/oauth2/v4/token": {},
}

// CheckServiceAccountKey checks a Google service account key before a client uses it: it must be a service account
// key (see googleutil.CompatibleServiceAccountJSON), and its token_uri must be one of Google's, because the client
// posts a signed assertion there, follows its redirects and returns the response in its error. The token_uri is
// checked in the mode read from Google.<d.Type>.tokenURIMode, Google.tokenURIMode, then FileManager.testConfigMode;
// in block mode it returns ErrTokenURI.
func CheckServiceAccountKey(conf *config.Config, s stats.Stats, d Dest, key []byte) error {
	if err := googleutil.CompatibleServiceAccountJSON(key); err != nil {
		return err
	}
	return checkTokenURI(conf, s, d, key)
}

func checkTokenURI(conf *config.Config, s stats.Stats, d Dest, key []byte) error {
	m := modeFor(conf, "Google."+d.Type+".tokenURIMode", "Google.tokenURIMode", "FileManager.testConfigMode")
	if m == modeOff {
		return nil
	}
	var parsed struct {
		TokenURI string `json:"token_uri"`
	}
	// Google's client uses encoding/json: the same parser is needed to read duplicate or differently-cased keys
	// the way it does. The client refuses malformed keys itself.
	if err := json.Unmarshal(key, &parsed); err != nil { // nolint: forbidigo
		return nil // nolint: nilerr
	}
	if _, ok := googleTokenURIs[parsed.TokenURI]; ok || parsed.TokenURI == "" {
		return nil
	}
	if err := report(m, s, d, tokenURIField); errors.Is(err, ErrBlocked) {
		return ErrTokenURI
	}
	return nil
}
