package restapi

import (
	"bytes"
	"context"
	"crypto"
	cryptorand "crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/hashicorp/go-retryablehttp"
	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/youmark/pkcs8"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

type fakeSnowflake struct {
	t      *testing.T
	server *httptest.Server
	key    *rsa.PrivateKey

	mu             sync.Mutex
	hostnameCalls  int
	exchanges      int
	tokenExpiresIn time.Duration
	opaqueTokens   bool   // tokens that aren't JWTs, whose expiry can't be read
	tokenBody      string // answers token exchanges with this body if set
	hostnameStatus []int  // status codes to answer the next hostname discoveries with, one each
	tokenStatus    []int  // status codes to answer the next token exchanges with, one each
	failNext       []int  // status codes to answer the next ingest calls with, one each
	requestIDs     []string
	appendBodies   [][]byte
	channels       map[string]*fakeChannel
	lastScope      string
	lastScp        any // the scp claim of the last token exchange's key-pair JWT, nil if absent
	openInProgress int // answer the next opens with ERR_OPEN_CHANNEL_IN_PROGRESS, this many of them
	rawLengths     []string
}

type fakeChannel struct {
	seq       int
	rowSeq    int
	committed *string
}

func withAccountURL(accountURL string) Opt {
	return func(o *options) {
		o.accountURL = strings.TrimSuffix(accountURL, "/")
	}
}

func newFakeSnowflake(t *testing.T) *fakeSnowflake {
	f := &fakeSnowflake{t: t, key: newTestKey(t), channels: map[string]*fakeChannel{}, tokenExpiresIn: time.Hour}
	f.server = httptest.NewTLSServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeSnowflake) client(role string) *Client {
	c, err := New(Config{Account: "xy12345.us-east-1", User: "loader", Role: role, PrivateKey: f.key},
		withAccountURL(f.server.URL), WithHTTPClient(f.server.Client()), WithRetries(3, time.Millisecond, 5*time.Millisecond))
	require.NoError(f.t, err)
	return c
}

func newFakeClient(t *testing.T) (*fakeSnowflake, *Client) {
	f := newFakeSnowflake(t)
	return f, f.client("LOADER_ROLE")
}

func (f *fakeSnowflake) host() string { return strings.TrimPrefix(f.server.URL, "https://") }

func refused(w http.ResponseWriter, statuses []int) ([]int, bool) {
	if len(statuses) == 0 {
		return nil, false
	}
	w.WriteHeader(statuses[0])
	return statuses[1:], true
}

func (f *fakeSnowflake) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	var ok bool
	switch r.URL.Path {
	case "/v2/streaming/hostname":
		f.hostnameCalls++
		if f.hostnameStatus, ok = refused(w, f.hostnameStatus); ok {
			return
		}
		require.Equal(f.t, "KEYPAIR_JWT", r.Header.Get(headerSnowflakeAuthorizationToken))
		f.verifyKeyPairJWT(r)
		_, _ = io.WriteString(w, f.host())
		return
	case "/oauth/token":
		f.exchanges++
		if f.tokenStatus, ok = refused(w, f.tokenStatus); ok {
			return
		}
		f.lastScp = f.verifyKeyPairJWT(r)["scp"]
		require.NoError(f.t, r.ParseForm())
		require.Equal(f.t, "urn:ietf:params:oauth:grant-type:jwt-bearer", r.Form.Get("grant_type"))
		f.lastScope = r.Form.Get("scope")
		scoped, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"n":   f.exchanges,
			"exp": time.Now().Add(f.tokenExpiresIn).Unix(),
		}).SignedString([]byte("secret"))
		require.NoError(f.t, err)
		w.Header().Set("Content-Type", contentTypeJSON)
		_, _ = io.WriteString(w, lo.CoalesceOrEmpty(f.tokenBody, lo.Ternary(f.opaqueTokens, "tok", scoped)))
		return
	}

	require.Equal(f.t, contentTypeJSON, r.Header.Get("Accept"))
	require.Equal(f.t, "OAUTH", r.Header.Get(headerSnowflakeAuthorizationToken))
	requestID := r.URL.Query().Get("requestId")
	_, err := uuid.Parse(requestID)
	require.NoError(f.t, err, "requestId must be a UUID")
	f.requestIDs = append(f.requestIDs, requestID)

	if len(f.failNext) > 0 {
		code := f.failNext[0]
		f.failNext, _ = refused(w, f.failNext)
		switch code {
		case http.StatusNotFound: // no body, as a proxy in the way answers
		case http.StatusUnauthorized:
		case http.StatusForbidden:
			_, _ = io.WriteString(w, `{"code":"ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED","message":"refused"}`)
		default:
			_, _ = io.WriteString(w, `{"code":"ERR_INTERNAL","message":"try again"}`)
		}
		return
	}
	body, err := io.ReadAll(r.Body)
	require.NoError(f.t, err)
	path := r.URL.Path
	switch {
	case r.Method == http.MethodPut && strings.Contains(path, "/channels/"):
		name := path[strings.LastIndex(path, "/")+1:]
		if strings.Contains(path, "/pipes/MISSING-STREAMING/") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED","error_code":"ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED","message":"Failed to retrieve table"}`)
			return
		}
		if f.openInProgress > 0 {
			f.openInProgress--
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"code":"ERR_OPEN_CHANNEL_IN_PROGRESS","message":"Channel open is in progress"}`)
			return
		}
		ch, ok := f.channels[name]
		if !ok {
			ch = &fakeChannel{}
			f.channels[name] = ch
		} else {
			ch.seq++
		}
		ch.rowSeq = 1
		f.writeJSON(w, map[string]any{
			"next_continuation_token": f.token(ch),
			"channel_status":          f.status(name, ch),
		})
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/rows"):
		require.Equal(f.t, contentTypeNDJSON, r.Header.Get("Content-Type"))
		require.Equal(f.t, "zstd", r.Header.Get("Content-Encoding"))
		require.True(f.t, strings.HasPrefix(r.Header.Get("User-Agent"), "RudderStack-Server "))
		f.rawLengths = append(f.rawLengths, r.Header.Get(headerUncompressedContentLength))
		parts := strings.Split(path, "/")
		ch := f.channels[parts[len(parts)-2]]
		require.NotNil(f.t, ch)
		require.Equal(f.t, f.token(ch), r.URL.Query().Get("continuationToken"))
		f.appendBodies = append(f.appendBodies, body)
		ch.rowSeq++
		end := r.URL.Query().Get("endOffsetToken")
		ch.committed = &end
		f.writeJSON(w, map[string]any{"next_continuation_token": f.token(ch), "status_code": 0})
	case r.Method == http.MethodPost && strings.HasSuffix(path, ":bulk-channel-status"):
		var req bulkChannelStatusRequest
		require.NoError(f.t, jsonrs.Unmarshal(body, &req))
		statuses := map[string]any{}
		for _, name := range req.ChannelNames {
			if ch, ok := f.channels[name]; ok {
				statuses[name] = f.status(name, ch)
			}
		}
		f.writeJSON(w, map[string]any{"channel_statuses": statuses})
	default:
		f.t.Fatalf("unexpected request %s %s", r.Method, path)
	}
}

func (f *fakeSnowflake) token(ch *fakeChannel) string {
	return strconv.Itoa(ch.seq) + "_" + strconv.Itoa(ch.rowSeq)
}

func (f *fakeSnowflake) status(name string, ch *fakeChannel) map[string]any {
	return map[string]any{
		"channel_name":                name,
		"channel_status_code":         ChannelStatusSuccess,
		"last_committed_offset_token": ch.committed,
		"rows_error_count":            0,
	}
}

func (f *fakeSnowflake) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", contentTypeJSON)
	require.NoError(f.t, jsonrs.NewEncoder(w).Encode(v))
}

func (f *fakeSnowflake) verifyKeyPairJWT(r *http.Request) jwt.MapClaims {
	signed := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(signed, claims, func(*jwt.Token) (any, error) { return &f.key.PublicKey, nil })
	require.NoError(f.t, err)
	require.Equal(f.t, "XY12345.LOADER", claims["sub"])
	require.True(f.t, strings.HasPrefix(claims["iss"].(string), "XY12345.LOADER.SHA256:"))
	return claims
}

func newTestKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(cryptorand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func requireAPIError(t *testing.T, err error, status int) (requestID, code string) {
	t.Helper()
	apiErr, ok := errors.AsType[*APIError](err)
	require.True(t, ok, "an API error: %v", err)
	require.Equal(t, status, apiErr.StatusCode)
	return apiErr.RequestID, apiErr.Code
}

var testChannel = ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", "TRACKS"), Channel: "dest-1-rudder-0"}

func TestClient(t *testing.T) {
	ctx := context.Background()

	t.Run("open, append and status", func(t *testing.T) {
		f, c := newFakeClient(t)
		open, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		require.Equal(t, "0_1", open.NextContinuationToken)
		require.True(t, open.ChannelStatus.Healthy())
		require.Empty(t, open.ChannelStatus.CommittedOffset())
		require.Equal(t, f.host(), f.lastScope, "the token is scoped to the ingest host")
		require.Equal(t, "session:role:LOADER_ROLE", f.lastScp, "the role is in the JWT's scp claim")

		chunks, oversized, err := chunkAll(DefaultCompressionLevel, [][]byte{[]byte(`{"ID":"1"}`), []byte(`{"ID":"2"}`)}, nil)
		require.NoError(t, err)
		require.Empty(t, oversized)
		require.Len(t, chunks, 1)
		res, err := c.AppendRows(ctx, testChannel, AppendRowsRequest{
			ContinuationToken: open.NextContinuationToken,
			StartOffsetToken:  "1",
			EndOffsetToken:    "2",
			Body:              chunks[0].Body,
		})
		require.NoError(t, err)
		require.Equal(t, "0_2", res.NextContinuationToken)
		require.Equal(t, "{\"ID\":\"1\"}\n{\"ID\":\"2\"}\n", string(decompress(t, f.appendBodies[0])))

		statuses, err := c.BulkChannelStatus(ctx, testChannel.PipeRef, []string{testChannel.Channel, "unknown"})
		require.NoError(t, err)
		require.Len(t, statuses, 1, "unknown channels are absent")
		st := statuses[testChannel.Channel]
		require.Equal(t, "2", st.CommittedOffset())
		require.Equal(t, 1, f.exchanges, "the scoped token is cached")
	})

	for _, tc := range []struct {
		name       string
		setup      func(f *fakeSnowflake)
		table      string
		wantStatus int    // of the error; 0 for none
		code       string // of the error, if checked
		requests   int
		tokens     int
	}{
		{name: "retryable errors are retried with the same request id", setup: func(f *fakeSnowflake) { f.failNext = []int{503, 429} }, requests: 3, tokens: 1},
		{name: "retries are bounded", setup: func(f *fakeSnowflake) { f.failNext = []int{500, 500, 500, 500, 500} }, wantStatus: 500, requests: 4, tokens: 1},
		{name: "a 401 or 403 refreshes the token once", setup: func(f *fakeSnowflake) { f.failNext = []int{401} }, requests: 2, tokens: 2},
		{name: "a second 401 or 403 isn't retried again", setup: func(f *fakeSnowflake) { f.failNext = []int{401, 403} }, wantStatus: 403, requests: 2, tokens: 2},
		{name: "a missing table is a typed error, not retried", setup: func(*fakeSnowflake) {}, table: "MISSING", wantStatus: 404, code: CodeTableDoesNotExist, requests: 1, tokens: 1},
		{name: "an open in progress is retried as every call is", setup: func(f *fakeSnowflake) { f.openInProgress = 2 }, requests: 3, tokens: 1},
		{name: "an open in progress that persists is returned, for the caller to fail the jobs", setup: func(f *fakeSnowflake) { f.openInProgress = 100 }, wantStatus: 409, code: CodeOpenChannelInProgress, requests: 4, tokens: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, c := newFakeClient(t)
			tc.setup(f)
			ref := testChannel
			if tc.table != "" {
				ref = ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", tc.table), Channel: "c"}
			}
			_, err := c.OpenChannel(ctx, ref)
			if tc.wantStatus == 0 {
				require.NoError(t, err)
			} else {
				requestID, code := requireAPIError(t, err, tc.wantStatus)
				require.Equal(t, f.requestIDs[0], requestID, "the error carries the request id it was sent with")
				if tc.code != "" {
					require.Equal(t, tc.code, code)
				}
			}
			require.Len(t, f.requestIDs, tc.requests)
			require.Equal(t, tc.tokens, f.exchanges)
			require.Len(t, lo.Uniq(f.requestIDs), 1, "retries keep the request id")
		})
	}

	t.Run("a token about to expire is refreshed", func(t *testing.T) {
		f := newFakeSnowflake(t)
		f.tokenExpiresIn = 2 * time.Minute // within the refresh margin
		c := f.client("LOADER_ROLE")
		_, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		_, err = c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		require.Equal(t, 2, f.exchanges)
	})

	t.Run("the uncompressed length is sent when known", func(t *testing.T) {
		f, c := newFakeClient(t)
		open, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		res, err := c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: open.NextContinuationToken, EndOffsetToken: "1", Body: bodyAt(t, [][]byte{[]byte(`{"a":1}`)}, DefaultCompressionLevel), RawBytes: 8})
		require.NoError(t, err)
		_, err = c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: res.NextContinuationToken, EndOffsetToken: "2", Body: bodyAt(t, [][]byte{[]byte(`{"a":2}`)}, DefaultCompressionLevel)})
		require.NoError(t, err)
		require.Equal(t, []string{"8", ""}, f.rawLengths)
	})
}

func TestClientAuthentication(t *testing.T) {
	ctx := context.Background()
	missingTable := ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", "MISSING"), Channel: "c"}
	status := func(_ *testing.T, c *Client) error {
		_, err := c.BulkChannelStatus(ctx, testChannel.PipeRef, []string{testChannel.Channel})
		return err
	}
	authenticate := func(_ *testing.T, c *Client) error { return c.Authenticate(ctx) }
	token := func(_ *testing.T, c *Client) error {
		_, err := c.tokens.Token(ctx, "ingest.example")
		return err
	}
	// openFailsThenStatus fails an open, then asks for status, so a case can count the host lookups that follow.
	openFailsThenStatus := func(ref ChannelRef) func(*testing.T, *Client) error {
		return func(t *testing.T, c *Client) error {
			_, err := c.OpenChannel(ctx, ref)
			require.Error(t, err)
			return status(t, c)
		}
	}

	t.Run("the ingest host is discovered once, then cached, even with concurrent callers", func(t *testing.T) {
		f := newFakeSnowflake(t)
		f.opaqueTokens = true
		c := f.client("")
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { assert.NoError(t, status(t, c)) })
		}
		wg.Wait()
		require.NoError(t, status(t, c))
		require.Equal(t, 1, f.hostnameCalls)
	})

	for _, tc := range []struct {
		name                        string
		failIngest                  int   // connection errors on the next ingest calls
		failNext                    []int // statuses of the next ingest calls
		hostnameStatus, tokenStatus []int
		tokenBody                   string
		call                        func(*testing.T, *Client) error
		wantStatus                  int   // of the error; 0 for none
		wantErr                     error // matched with errors.Is
		hostnameCalls, exchanges    int
	}{
		{name: "a connection error that outlasts the retries makes the next call look the host up again", failIngest: 4, call: openFailsThenStatus(testChannel), hostnameCalls: 2, exchanges: 1},
		{name: "a 404 without Snowflake's error body that outlasts the retries does too", failNext: []int{404, 404, 404, 404}, call: openFailsThenStatus(testChannel), hostnameCalls: 2, exchanges: 1},
		{name: "a 404 naming a missing table keeps the host", call: openFailsThenStatus(missingTable), hostnameCalls: 1, exchanges: 1},
		{name: "Authenticate discovers the host and exchanges a token, both kept for the calls that follow", hostnameCalls: 1, exchanges: 1, call: func(t *testing.T, c *Client) error {
			return errors.Join(authenticate(t, c), status(t, c))
		}},
		{name: "a refused discovery is an API error with its status", hostnameStatus: []int{http.StatusUnauthorized}, call: authenticate, wantStatus: http.StatusUnauthorized, hostnameCalls: 1},
		{name: "a 503 on discovery is retried, as the token exchange is", hostnameStatus: []int{http.StatusServiceUnavailable}, call: status, hostnameCalls: 2, exchanges: 1},
		{name: "a 401 on discovery isn't", hostnameStatus: []int{http.StatusUnauthorized}, call: status, wantStatus: http.StatusUnauthorized, hostnameCalls: 1},
		{name: "a 503 on the token exchange is retried", tokenStatus: []int{http.StatusServiceUnavailable}, call: token, exchanges: 2},
		{name: "a 400 on the token exchange isn't", tokenStatus: []int{http.StatusBadRequest}, call: token, wantStatus: http.StatusBadRequest, exchanges: 1},
		{name: "an empty token fails the exchange", tokenBody: "\n", call: token, wantErr: errEmptyToken, exchanges: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeSnowflake(t)
			f.opaqueTokens = true
			f.failNext, f.hostnameStatus, f.tokenStatus, f.tokenBody = tc.failNext, tc.hostnameStatus, tc.tokenStatus, tc.tokenBody
			transport := &failingTransport{next: f.server.Client().Transport, failures: tc.failIngest}
			c, err := New(Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: f.key},
				withAccountURL(f.server.URL), WithHTTPClient(&http.Client{Transport: transport}), WithRetries(3, time.Millisecond, 5*time.Millisecond))
			require.NoError(t, err)

			err = tc.call(t, c)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantStatus != 0:
				requireAPIError(t, err, tc.wantStatus)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, tc.hostnameCalls, f.hostnameCalls)
			require.Equal(t, tc.exchanges, f.exchanges)
		})
	}
}

func TestJitteredBackoff(t *testing.T) {
	seen := map[time.Duration]bool{}
	for attempt := range 4 {
		base := retryablehttp.DefaultBackoff(time.Second, time.Minute, attempt, nil)
		for range 50 {
			wait := jitteredBackoff(time.Second, time.Minute, attempt, nil)
			require.GreaterOrEqual(t, wait, base)
			require.Less(t, wait, base+base/2)
			seen[wait] = true
		}
	}
	require.Greater(t, len(seen), 4, "waits are jittered")
	require.Zero(t, jitteredBackoff(0, 0, 0, nil))
}

func TestErrorHandlingFollowsSnowflakeDocs(t *testing.T) {
	for _, tc := range []struct {
		status    int
		body      string
		retryable bool
	}{
		{status: 500, body: `{"code":"X","message":"m"}`, retryable: true},
		{status: 429, body: `{"code":"X","message":"m"}`, retryable: true},
		{status: 408, body: `{"code":"X","message":"m"}`, retryable: true},
		{status: 499, body: `{"code":"X","message":"m"}`, retryable: true},
		{status: 404, body: `<html>not found</html>`, retryable: true}, // no code: not the API's answer
		{status: 404, body: `{"code":"ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED","message":"m"}`, retryable: false},
		{status: 409, body: `{"code":"ERR_OPEN_CHANNEL_IN_PROGRESS","message":"m"}`, retryable: true},
		{status: 409, body: `{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA","message":"m"}`, retryable: false},
		{status: 400, body: `{"code":"X","message":"m"}`, retryable: false},
		{status: 403, body: `{"code":"X","message":"m"}`, retryable: false},
	} {
		require.Equal(t, tc.retryable, newAPIError(tc.status, []byte(tc.body)).retryable(), "%d %s", tc.status, tc.body)
	}

	// Errors carry identifiers only, never Snowflake's message.
	for _, tc := range []struct {
		name, body, requestID, wantError string
		status                           int
	}{
		{name: "a proxy's page", status: http.StatusBadGateway, body: `<html><body>proxy error, upstream 10.0.0.1</body></html>`, wantError: "snowflake responded with status 502"},
		{
			name: "Snowflake's error", status: http.StatusBadRequest, body: `{"code":"ERR_X","message":"row 3: value 'jane@example.com' is not a NUMBER"}`, requestID: "req-1",
			wantError: "snowflake responded with status 400, code ERR_X, request id req-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			apiErr := newAPIError(tc.status, []byte(tc.body))
			apiErr.RequestID = tc.requestID
			require.Equal(t, tc.wantError, apiErr.Error())
		})
	}
}

func TestParsePrivateKey(t *testing.T) {
	key := newTestKey(t)
	pkcs8DER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	encode := func(blockType string, der []byte) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}))
	}
	encrypt := func(cipher pkcs8.Cipher, hash crypto.Hash) string {
		der, err := pkcs8.MarshalPrivateKey(key, []byte("secret"), &pkcs8.Opts{
			Cipher:  cipher,
			KDFOpts: pkcs8.PBKDF2Opts{SaltSize: 8, IterationCount: 2048, HMACHash: hash},
		})
		require.NoError(t, err)
		return encode("ENCRYPTED PRIVATE KEY", der)
	}

	for _, tc := range []struct {
		name, pem, passphrase string
		wantErr               bool
	}{
		{name: "pkcs8", pem: encode("PRIVATE KEY", pkcs8DER)},
		{name: "triple-des (HP SDK fails)", pem: encrypt(pkcs8.TripleDESCBC, crypto.SHA256), passphrase: "secret"},
		{name: "aes-256 sha-1", pem: encrypt(pkcs8.AES256CBC, crypto.SHA1), passphrase: "secret"},
		{name: "wrong passphrase", pem: encrypt(pkcs8.AES256CBC, crypto.SHA256), passphrase: "wrong", wantErr: true},
		{name: "missing passphrase", pem: encrypt(pkcs8.AES256CBC, crypto.SHA256), wantErr: true},
		{name: "PKCS#1, which the SQL connection rejects too", pem: encode("RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key)), wantErr: true},
		{name: "not a PEM", pem: "garbage", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParsePrivateKey(tc.pem, tc.passphrase)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, key.Equal(parsed))
		})
	}
}

func chunkAll(level zstd.EncoderLevel, rows [][]byte, setup func(*Stream)) (chunks []Chunk, oversized []int, err error) {
	s, err := NewStream(level, func(c Chunk) { chunks = append(chunks, c) }, func(row int) { oversized = append(oversized, row) })
	if err != nil {
		return nil, nil, err
	}
	if setup != nil {
		setup(s)
	}
	for _, row := range rows {
		s.Add(row)
	}
	s.Flush()
	return chunks, oversized, nil
}

func decompress(t *testing.T, body []byte) []byte {
	t.Helper()
	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer dec.Close()
	out, err := dec.DecodeAll(body, nil)
	require.NoError(t, err)
	return out
}

func requireChunksCover(t *testing.T, rows [][]byte, chunks []Chunk, oversized []int, maxBody int) {
	t.Helper()
	isOversized := make(map[int]bool, len(oversized))
	for _, i := range oversized {
		isOversized[i] = true
	}
	next := 0
	for _, c := range chunks {
		for isOversized[next] {
			next++
		}
		require.Equal(t, next, c.FirstRow, "chunks are contiguous and in order")
		require.LessOrEqual(t, len(c.Body), maxBody, "no body above the limit")
		var want bytes.Buffer
		for i := c.FirstRow; i <= c.LastRow; i++ {
			require.False(t, isOversized[i], "an oversized row is in no chunk")
			want.Write(rows[i])
			want.WriteByte('\n')
		}
		require.Equal(t, want.Bytes(), decompress(t, c.Body))
		next = c.LastRow + 1
	}
	for isOversized[next] {
		next++
	}
	require.Equal(t, len(rows), next, "every row is sent or oversized")
}

func TestStreamRatio(t *testing.T) {
	rows := testRows(3000, true, 5)
	var raw, body int
	s, err := NewStream(DefaultCompressionLevel, func(ch Chunk) {
		body += len(ch.Body)
		for _, row := range rows[ch.FirstRow : ch.LastRow+1] {
			raw += len(row) + 1
		}
	}, func(int) {})
	require.NoError(t, err)
	require.Zero(t, s.Ratio(), "nothing sent")
	for _, row := range rows {
		s.Add(row)
	}
	s.Flush()
	require.InDelta(t, float64(body)/float64(raw), s.Ratio(), 1e-9)
	require.Less(t, s.Ratio(), 0.5, "event rows compress well")
}

func TestChunkRawBytes(t *testing.T) {
	require.Equal(t, int(maxRequestBodyBytes/unmeasuredRatio), ChunkRawBytes(0), "the ratio unknown")
	require.Equal(t, int(maxRequestBodyBytes/0.25), ChunkRawBytes(0.25), "as many as compress to a full request")
	require.Equal(t, maxRequestBodyBytes, ChunkRawBytes(1), "incompressible rows")
}

func TestStream(t *testing.T) {
	t.Run("splits poorly compressible rows to fit, in order, and chunks are nearly full", func(t *testing.T) {
		rows := testRows(2000, false, 3) // about 2 MB, which compresses by a quarter only
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.maxBodyBytes = 20_000 })
		require.NoError(t, err)
		require.Empty(t, oversized)
		requireChunksCover(t, rows, chunks, oversized, 20_000)
		for _, ch := range chunks[:len(chunks)-1] {
			require.Greater(t, len(ch.Body), 18_000, "closed only once the next row might not fit")
		}
	})

	t.Run("compressible rows fill each chunk but the last", func(t *testing.T) {
		// Bodies of 1 MB rather than 4, for speed: each still spans several zstd blocks.
		const maxBody = 1_000_000
		rows := testRows(30_000, true, 9)
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.maxBodyBytes = maxBody })
		require.NoError(t, err)
		require.Empty(t, oversized)
		requireChunksCover(t, rows, chunks, nil, maxBody)
		require.Greater(t, len(chunks), 2)
		for _, ch := range chunks[:len(chunks)-1] {
			require.Greater(t, len(ch.Body), maxBody*97/100, "a full chunk")
		}
	})

	t.Run("rows too large for any request are oversized, however the chunks are cut", func(t *testing.T) {
		rows := testRows(300, false, 11)
		rows[120] = bytes.Join(testRows(300, false, 12), []byte(",")) // about 300 KB of random data
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.maxBodyBytes = 100_000 })
		require.NoError(t, err)
		require.Equal(t, []int{120}, oversized)
		requireChunksCover(t, rows, chunks, oversized, 100_000)
	})
}

func bodyAt(t *testing.T, rows [][]byte, level zstd.EncoderLevel) []byte {
	t.Helper()
	chunks, oversized, err := chunkAll(level, rows, nil)
	require.NoError(t, err)
	require.Empty(t, oversized)
	require.Len(t, chunks, 1)
	requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
	raw := 0
	for _, row := range rows {
		raw += len(row) + 1
	}
	require.Equal(t, raw, chunks[0].RawBytes, "the rows and their newlines")
	return chunks[0].Body
}

func TestCompressionLevel(t *testing.T) {
	rows := testRows(200, true, 8)
	fastest := bodyAt(t, rows, zstd.SpeedFastest)
	require.Less(t, len(bodyAt(t, rows, zstd.SpeedBestCompression)), len(fastest), "a higher level compresses smaller")
}

// Random rows shrink by only a quarter, so a full chunk of them must be split.
func testRows(n int, compressible bool, seed uint64) [][]byte {
	r := mrand.New(mrand.NewPCG(seed, ^seed))
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	random := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		return string(b)
	}
	events := []string{"Product Viewed", "Order Completed", "Signed Up", "Page Viewed", "Cart Viewed", "Search Performed"}
	rows := make([][]byte, n)
	for i := range rows {
		if !compressible {
			rows[i] = fmt.Appendf(nil, `{"ID":"id-%d","PAYLOAD":%q}`, i, random(1000))
			continue
		}
		rows[i] = fmt.Appendf(nil, `{"ANONYMOUS_ID":%q,"CHANNEL":"web","CONTEXT_IP":"%d.%d.%d.%d","CONTEXT_LIBRARY_NAME":"RudderLabs JavaScript SDK",`+
			`"CONTEXT_LOCALE":"en-US","CONTEXT_PAGE_URL":"https://www.example.com/products?utm_source=google&ref=%s","CONTEXT_TRAITS":{"email":"user-%d@example.com","plan":"pro"},`+
			`"CONTEXT_USER_AGENT":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",`+
			`"EVENT":%q,"ID":%q,"ORIGINAL_TIMESTAMP":"2026-11-03T09:%02d:%02d.%03dZ","PROPERTIES":{"sku":"SKU-%s","price":%.2f,"currency":"USD","quantity":%d},`+
			`"RECEIVED_AT":"2026-11-03T09:%02d:%02d.%03dZ","REVENUE":%.2f,"SENT_AT":"2026-11-03T09:%02d:%02d.%03dZ","TIMESTAMP":"2026-11-03T09:%02d:%02d.%03dZ","USER_ID":"user-%d","UUID_TS":"2026-11-03T09:%02d:%02d.%03dZ"}`,
			random(36), r.IntN(223)+1, r.IntN(256), r.IntN(256), r.IntN(256), random(12), r.IntN(n), events[r.IntN(len(events))], random(36),
			r.IntN(60), r.IntN(60), r.IntN(1000), random(8), r.Float64()*200, 1+r.IntN(5),
			r.IntN(60), r.IntN(60), r.IntN(1000), r.Float64()*200, r.IntN(60), r.IntN(60), r.IntN(1000), r.IntN(60), r.IntN(60), r.IntN(1000), r.IntN(n), r.IntN(60), r.IntN(60), r.IntN(1000))
	}
	return rows
}

// failingTransport fails the next ingest calls with a connection error; host discovery and token exchanges pass.
type failingTransport struct {
	next     http.RoundTripper
	mu       sync.Mutex
	failures int
}

func (t *failingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.mu.Lock()
	fail := t.failures > 0 && r.URL.Path != "/v2/streaming/hostname" && r.URL.Path != "/oauth/token"
	if fail {
		t.failures--
	}
	t.mu.Unlock()
	if fail {
		return nil, errors.New("connection refused")
	}
	return t.next.RoundTrip(r)
}
