package restapi

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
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
	jwtLifetime          = 59 * time.Minute // Snowflake caps a JWT at one hour
	defaultTokenLifetime = time.Hour
	tokenRefreshMargin   = 5 * time.Minute
)

type tokenSource struct {
	issuer     string // qualified user and public key fingerprint
	subject    string
	role       string
	key        *rsa.PrivateKey
	accountURL string
	httpClient *http.Client // account host

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

// ParsePrivateKey also decrypts PBES2 keys, which the HP SDK can't.
func ParsePrivateKey(pemContent, passphrase string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemContent))
	if block == nil {
		return nil, fmt.Errorf("decoding private key: %w", errNoPEMBlock)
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

func newTokenSource(conf Config, accountURL string, httpClient *http.Client) (*tokenSource, error) {
	fingerprint, err := publicKeyFingerprint(conf.PrivateKey)
	if err != nil {
		return nil, err
	}
	locator, _, _ := strings.Cut(conf.Account, ".")
	user := strings.ToUpper(locator) + "." + strings.ToUpper(conf.User)
	return &tokenSource{
		issuer:     user + "." + fingerprint,
		subject:    user,
		role:       conf.Role,
		key:        conf.PrivateKey,
		accountURL: accountURL,
		httpClient: httpClient,
	}, nil
}

func publicKeyFingerprint(key *rsa.PrivateKey) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return "", fmt.Errorf("marshalling public key: %w", err)
	}
	sum := sha256.Sum256(der)
	return "SHA256:" + base64.StdEncoding.EncodeToString(sum[:]), nil
}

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

func (ts *tokenSource) Invalidate() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.token = ""
}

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
		return "", time.Time{}, fmt.Errorf("sending token request: %w", err)
	}
	defer func() { httputil.CloseResponse(resp) }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("reading token response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, newAPIError(resp.StatusCode, body)
	}
	token := strings.TrimSpace(string(body)) // the raw token, not the documented {"token": ...}
	if token == "" {
		return "", time.Time{}, fmt.Errorf("exchanging token: %w", errEmptyToken)
	}
	return token, ts.expiry(token), nil
}

// Snowflake reads the exchanged token's role from the scp claim.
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

func (ts *tokenSource) expiry(token string) time.Time {
	var claims jwt.RegisteredClaims
	// Only exp is read, to time the refresh; Snowflake verifies the token.
	if _, _, err := jwt.NewParser().ParseUnverified(token, &claims); err == nil && claims.ExpiresAt != nil {
		return claims.ExpiresAt.Time
	}
	return timeutil.Now().Add(defaultTokenLifetime)
}
