package restapi

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/youmark/pkcs8"

	"github.com/rudderlabs/rudder-server/utils/httputil"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
)

const (
	// jwtLifetime is how long a key-pair JWT is valid for: 59 minutes, as Snowflake's Java ingest SDK signs them
	// (JWTManager.LIFETIME_IN_MINUTES, https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/connection/JWTManager.java#L27).
	// Snowflake rejects a JWT valid for more than an hour.
	jwtLifetime = 59 * time.Minute
	// defaultTokenLifetime is used when the scoped token's expiry can't be read from it. Snowflake documents the token
	// as opaque, and its HP REST example refreshes it every 50 minutes without reading it
	// (https://github.com/snowflakedb/snowpipe-streaming-sdk-examples/blob/356f25406d395737e6a6cb816919ae4467689253/python-rest-example/elastic_channel_quickstart.py#L225-L226).
	// Scoped tokens are one-hour JWTs today.
	defaultTokenLifetime = time.Hour
	// tokenRefreshMargin is how long before expiry a scoped token is refreshed. Our own choice.
	tokenRefreshMargin = 5 * time.Minute
)

// ParsePrivateKey parses a PEM encoded PKCS#8 RSA private key, encrypted (PBES2 with AES or Triple-DES, which the
// Snowflake HP SDK can't decrypt) or not. It accepts the same keys as the SQL connection.
func ParsePrivateKey(pemContent, passphrase string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemContent))
	if block == nil {
		return nil, errors.New("decoding private key: no PEM block found")
	}
	var opts [][]byte
	if passphrase != "" {
		opts = append(opts, []byte(passphrase))
	}
	key, err := pkcs8.ParsePKCS8PrivateKeyRSA(block.Bytes, opts...)
	if err != nil {
		return nil, fmt.Errorf("parsing private key: %w", err)
	}
	return key, nil
}

// qualifiedUser returns the user as key-pair JWT claims name it: the account part before the first '.', then the user,
// upper-cased, as Snowflake's Java ingest SDK derives them (SecurityManager.parseAccount,
// https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/connection/SecurityManager.java#L69-L80, and JWTManager,
// https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/connection/JWTManager.java#L116-L122).
func qualifiedUser(account, user string) string {
	locator, _, _ := strings.Cut(account, ".")
	return strings.ToUpper(locator) + "." + strings.ToUpper(user)
}

// publicKeyFingerprint returns the SHA256 fingerprint of the public key, as Snowflake expects it in the JWT issuer.
func publicKeyFingerprint(key *rsa.PrivateKey) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return "", fmt.Errorf("marshalling public key: %w", err)
	}
	sum := sha256.Sum256(der)
	return "SHA256:" + base64.StdEncoding.EncodeToString(sum[:]), nil
}

// tokenSource issues and caches the scoped OAuth token used for every ingest call.
// It is safe for concurrent use.
type tokenSource struct {
	issuer     string // the key-pair JWT's iss claim: the qualified user and the public key's fingerprint
	subject    string // the key-pair JWT's sub claim: the qualified user
	role       string
	key        *rsa.PrivateKey
	accountURL string
	httpClient *http.Client // retried

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

// newTokenSource returns the token source of the user conf names, exchanging tokens at accountURL with httpClient.
func newTokenSource(conf Config, accountURL string, httpClient *http.Client) (*tokenSource, error) {
	fingerprint, err := publicKeyFingerprint(conf.PrivateKey)
	if err != nil {
		return nil, err
	}
	user := qualifiedUser(conf.Account, conf.User)
	return &tokenSource{
		issuer:     user + "." + fingerprint,
		subject:    user,
		role:       conf.Role,
		key:        conf.PrivateKey,
		accountURL: accountURL,
		httpClient: httpClient,
	}, nil
}

// keyPairJWT returns a freshly signed key-pair JWT. The configured role, if any, is in its scp claim, where Snowflake
// reads the role of the tokens exchanged for it.
func (ts *tokenSource) keyPairJWT() (string, error) {
	now := timeutil.Now()
	claims := jwt.MapClaims{
		"iss": ts.issuer,
		"sub": ts.subject,
		"iat": now.Unix(),
		"exp": now.Add(jwtLifetime).Unix(),
	}
	if ts.role != "" {
		claims["scp"] = "session:role:" + ts.role
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(ts.key)
	if err != nil {
		return "", fmt.Errorf("signing jwt: %w", err)
	}
	return signed, nil
}

// Token returns a scoped OAuth token for the given ingest host, exchanging a new one if the cached one is about to expire.
func (ts *tokenSource) Token(ctx context.Context, ingestHost string) (string, error) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.token != "" && timeutil.Now().Before(ts.expiresAt.Add(-tokenRefreshMargin)) {
		return ts.token, nil
	}
	token, expiresAt, err := ts.exchange(ctx, ingestHost)
	if err != nil {
		return "", err
	}
	ts.token, ts.expiresAt = token, expiresAt
	return token, nil
}

// Invalidate drops the cached token if it is the rejected one, which a request was refused with, so that the next call
// to [tokenSource.Token] exchanges a new one. A token cached since is kept: another request refused at the same time
// may already have refreshed it, so concurrent 401s on one token cause a single exchange. An empty rejected token,
// when the refused request's token is unknown, drops whatever is cached.
func (ts *tokenSource) Invalidate(rejected string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if rejected == "" || ts.token == rejected {
		ts.token = ""
	}
}

// exchange trades a key-pair JWT for a token scoped to the ingest host, and to the role of the JWT's scp claim.
func (ts *tokenSource) exchange(ctx context.Context, ingestHost string) (string, time.Time, error) {
	signed, err := ts.keyPairJWT()
	if err != nil {
		return "", time.Time{}, err
	}
	form := url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"scope":      {ingestHost},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.accountURL+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("creating token request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := ts.httpClient.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sending token request: %w", withoutURL(err))
	}
	defer func() { httputil.CloseResponse(resp) }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("reading token response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, newAPIError(resp.StatusCode, body)
	}
	// The token comes back as the raw JWT, even though the content type says JSON.
	token := strings.Trim(strings.TrimSpace(string(body)), `"`)
	if token == "" {
		return "", time.Time{}, errors.New("exchanging token: empty token in response")
	}
	return token, ts.expiry(token), nil
}

// expiry reads the exp claim of the scoped token without verifying it, falling back to defaultTokenLifetime.
func (ts *tokenSource) expiry(token string) time.Time {
	var claims jwt.RegisteredClaims
	if _, _, err := jwt.NewParser().ParseUnverified(token, &claims); err == nil && claims.ExpiresAt != nil {
		return claims.ExpiresAt.Time
	}
	return timeutil.Now().Add(defaultTokenLifetime)
}
