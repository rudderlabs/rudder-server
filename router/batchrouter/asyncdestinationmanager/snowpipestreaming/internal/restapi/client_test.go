package restapi

import (
	"bytes"
	"context"
	"crypto"
	cryptorand "crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/youmark/pkcs8"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/testhelper/rand"
)

// A fake Snowflake account and ingest host, and clients of it.

// fakeSnowflake is an in-memory Snowflake account and ingest host: a hostname endpoint, a token exchange, and channels
// with continuation tokens.
type fakeSnowflake struct {
	t      *testing.T
	server *httptest.Server
	key    *rsa.PublicKey

	mu             sync.Mutex
	tokensIssued   int
	tokenExpiresIn time.Duration
	failNext       []int // status codes to answer before handling the next ingest call
	rejectToken    bool  // answer the next ingest call with 401
	forbid         int   // answer the next ingest calls with 403, this many of them
	requestIDs     []string
	appendBodies   [][]byte
	channels       map[string]*fakeChannel
	lastScope      string
	lastScp        any // the scp claim of the last token exchange's key-pair JWT, nil if absent
	openInProgress int // answer the next opens with ERR_OPEN_CHANNEL_IN_PROGRESS, this many of them
	opens          int
	rawLengths     []string // the uncompressed length header of each append
}

type fakeChannel struct {
	seq       int
	rowSeq    int
	committed *string
}

func newFakeSnowflake(t *testing.T, key *rsa.PublicKey) *fakeSnowflake {
	f := &fakeSnowflake{t: t, key: key, channels: map[string]*fakeChannel{}, tokenExpiresIn: time.Hour}
	f.server = httptest.NewTLSServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeSnowflake) host() string { return strings.TrimPrefix(f.server.URL, "https://") }

func (f *fakeSnowflake) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch r.URL.Path {
	case "/v2/streaming/hostname":
		require.Equal(f.t, "KEYPAIR_JWT", r.Header.Get(headerSnowflakeAuthorizationToken))
		f.verifyKeyPairJWT(r)
		_, _ = io.WriteString(w, f.host())
		return
	case "/oauth/token":
		f.lastScp = f.verifyKeyPairJWT(r)["scp"]
		require.NoError(f.t, r.ParseForm())
		require.Equal(f.t, "urn:ietf:params:oauth:grant-type:jwt-bearer", r.Form.Get("grant_type"))
		f.lastScope = r.Form.Get("scope")
		f.tokensIssued++
		scoped, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"n":   f.tokensIssued,
			"exp": time.Now().Add(f.tokenExpiresIn).Unix(),
		}).SignedString([]byte("secret"))
		require.NoError(f.t, err)
		w.Header().Set("Content-Type", contentTypeJSON)
		_, _ = io.WriteString(w, scoped)
		return
	}

	// ingest calls
	require.Equal(f.t, contentTypeJSON, r.Header.Get("Accept"))
	require.Equal(f.t, "OAUTH", r.Header.Get(headerSnowflakeAuthorizationToken))
	requestID := r.URL.Query().Get("requestId")
	_, err := uuid.Parse(requestID)
	require.NoError(f.t, err, "requestId must be a UUID")
	f.requestIDs = append(f.requestIDs, requestID)

	if f.rejectToken {
		f.rejectToken = false
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if f.forbid > 0 {
		f.forbid--
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"code":"ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED","message":"refused"}`)
		return
	}
	if len(f.failNext) > 0 {
		code := f.failNext[0]
		f.failNext = f.failNext[1:]
		w.WriteHeader(code)
		_, _ = io.WriteString(w, `{"code":"ERR_INTERNAL","message":"try again"}`)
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
		f.opens++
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
	_, err := jwt.ParseWithClaims(signed, claims, func(*jwt.Token) (any, error) { return f.key, nil })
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

func newTestClient(t *testing.T, f *fakeSnowflake, key *rsa.PrivateKey) *Client {
	t.Helper()
	return newClientOf(t, f.server, Config{Account: "xy12345.us-east-1", User: "loader", Role: "LOADER_ROLE", PrivateKey: key})
}

// newClientOf returns a client of the fake account and ingest host srv, which trusts its certificate and retries
// quickly.
func newClientOf(t *testing.T, srv *httptest.Server, conf Config) *Client {
	t.Helper()
	c, err := New(conf, WithAccountURL(srv.URL), WithHTTPClient(srv.Client()), WithRetries(3, time.Millisecond, 5*time.Millisecond))
	require.NoError(t, err)
	return c
}

// countingSnowflake is a minimal account and ingest host that counts hostname discoveries. Ingest calls answer an
// empty bulk channel status.
type countingSnowflake struct {
	server        *httptest.Server
	hostnameCalls atomic.Int32
}

func newCountingSnowflake(t *testing.T) *countingSnowflake {
	t.Helper()
	f := &countingSnowflake{}
	f.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/streaming/hostname":
			f.hostnameCalls.Add(1)
			_, _ = io.WriteString(w, strings.TrimPrefix(f.server.URL, "https://"))
		case "/oauth/token":
			_, _ = io.WriteString(w, "tok")
		default:
			_, _ = io.WriteString(w, `{"channel_statuses":{}}`)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

// requireCode checks that err is an API error with the given error code.
func requireCode(t *testing.T, err error, code string) {
	t.Helper()
	apiErr, ok := errors.AsType[*APIError](err)
	require.True(t, ok, "an API error: %v", err)
	require.Equal(t, code, apiErr.Code)
}

var testChannel = ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", "TRACKS"), Channel: "dest-1-rudder-0"}

// Client.

func TestClient(t *testing.T) {
	ctx := context.Background()

	t.Run("open, append and status", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)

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
		require.Equal(t, 1, f.tokensIssued, "the scoped token is cached")
	})

	for _, tc := range []struct {
		name       string
		setup      func(f *fakeSnowflake)
		table      string
		wantStatus int // of the error; 0 for none
		requests   int
		tokens     int
	}{
		{name: "retryable errors are retried with the same request id", setup: func(f *fakeSnowflake) { f.failNext = []int{503, 429} }, requests: 3, tokens: 1},
		{name: "retries are bounded", setup: func(f *fakeSnowflake) { f.failNext = []int{500, 500, 500, 500, 500} }, wantStatus: 500, requests: 4, tokens: 1},
		{name: "a 401 refreshes the token once", setup: func(f *fakeSnowflake) { f.rejectToken = true }, requests: 2, tokens: 2},
		{name: "a 403 refreshes the token once", setup: func(f *fakeSnowflake) { f.forbid = 1 }, requests: 2, tokens: 2},
		{name: "a 403 with a refreshed token isn't retried again", setup: func(f *fakeSnowflake) { f.forbid = 3 }, wantStatus: 403, requests: 2, tokens: 2},
		{name: "a missing table is a typed error, not retried", setup: func(*fakeSnowflake) {}, table: "MISSING", wantStatus: 404, requests: 1, tokens: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := newTestKey(t)
			f := newFakeSnowflake(t, &key.PublicKey)
			c := newTestClient(t, f, key)
			tc.setup(f)
			ref := testChannel
			if tc.table != "" {
				ref = ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", tc.table), Channel: "c"}
			}
			_, err := c.OpenChannel(ctx, ref)
			if tc.wantStatus == 0 {
				require.NoError(t, err)
			} else {
				apiErr, ok := errors.AsType[*APIError](err)
				require.True(t, ok, err)
				require.Equal(t, tc.wantStatus, apiErr.StatusCode)
				require.Equal(t, f.requestIDs[0], apiErr.RequestID, "the error carries the request id it was sent with")
			}
			require.Len(t, f.requestIDs, tc.requests)
			require.Equal(t, tc.tokens, f.tokensIssued)
			if tc.table == "MISSING" {
				requireCode(t, err, CodeTableDoesNotExist)
			}
			if len(f.requestIDs) == 3 {
				require.Equal(t, f.requestIDs[0], f.requestIDs[2])
			}
		})
	}

	t.Run("a token about to expire is refreshed", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		f.tokenExpiresIn = 2 * time.Minute // within the refresh margin
		c := newTestClient(t, f, key)
		_, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		_, err = c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		require.Equal(t, 2, f.tokensIssued)
	})

	t.Run("bodies above 4 MB are refused before sending", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)
		_, err := c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: "0_1", Body: make([]byte, maxRequestBodyBytes+1)})
		requireCode(t, err, CodeRequestBodyTooLarge)
		require.Empty(t, f.requestIDs)
	})

	t.Run("the ingest host is discovered once, then cached, even with concurrent callers", func(t *testing.T) {
		f := newCountingSnowflake(t)
		c := newClientOf(t, f.server, Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: newTestKey(t)})
		status := func() error {
			_, err := c.BulkChannelStatus(ctx, testChannel.PipeRef, []string{testChannel.Channel})
			return err
		}
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { assert.NoError(t, status()) })
		}
		wg.Wait()
		require.NoError(t, status())
		require.EqualValues(t, 1, f.hostnameCalls.Load())
	})
}

// TestErrorHandlingFollowsSnowflakeDocs pins the retry rules of Snowflake's high-performance error-handling page.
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
		{status: 404, body: `<html>not found</html>`, retryable: true}, // neither a code nor a message: not the API's answer
		{status: 404, body: `{"code":"","message":"channel not found"}`, retryable: false},
		{status: 409, body: `{"code":"ERR_OPEN_CHANNEL_IN_PROGRESS","message":"m"}`, retryable: true},
		{status: 409, body: `{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA","message":"m"}`, retryable: false},
		{status: 400, body: `{"code":"X","message":"m"}`, retryable: false},
		{status: 403, body: `{"code":"X","message":"m"}`, retryable: false},
	} {
		require.Equal(t, tc.retryable, newAPIError(tc.status, []byte(tc.body)).retryable(), "%d %s", tc.status, tc.body)
	}

	t.Run("errors carry identifiers only: Snowflake's message is kept apart for debug logs", func(t *testing.T) {
		html := newAPIError(http.StatusBadGateway, []byte(`<html><body>proxy error, upstream 10.0.0.1</body></html>`))
		require.Equal(t, "snowflake responded with status 502", html.Error())

		structured := newAPIError(http.StatusBadRequest, []byte(`{"code":"ERR_X","message":"row 3: value 'jane@example.com' is not a NUMBER"}`))
		require.Equal(t, "row 3: value 'jane@example.com' is not a NUMBER", structured.Message, "kept for debug logs")
		structured.RequestID = "req-1"
		require.Equal(t, "snowflake responded with status 400, code ERR_X, request id req-1", structured.Error())
	})
}

// Authentication.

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

	for name, pemContent := range map[string]string{
		"pkcs8":                     encode("PRIVATE KEY", pkcs8DER),
		"triple-des (HP SDK fails)": encrypt(pkcs8.TripleDESCBC, crypto.SHA256),
		"aes-256 sha-1":             encrypt(pkcs8.AES256CBC, crypto.SHA1),
	} {
		passphrase := lo.Ternary(strings.Contains(pemContent, "ENCRYPTED"), "secret", "")
		parsed, err := ParsePrivateKey(pemContent, passphrase)
		require.NoError(t, err, name)
		require.True(t, key.Equal(parsed), name)
	}

	for name, in := range map[string][2]string{
		"wrong passphrase":                             {encrypt(pkcs8.AES256CBC, crypto.SHA256), "wrong"},
		"missing passphrase":                           {encrypt(pkcs8.AES256CBC, crypto.SHA256), ""},
		"PKCS#1, which the SQL connection rejects too": {encode("RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key)), ""},
		"not a PEM":                                    {"garbage", ""},
	} {
		_, err := ParsePrivateKey(in[0], in[1])
		require.Error(t, err, name)
	}
}

// Stream.

// chunkAll returns the chunks of the rows, in order, and the rows too large for any request, as a stream at the given
// level cuts them; setup, if not nil, adjusts the stream before the first row.
func chunkAll(level zstd.EncoderLevel, rows [][]byte, setup func(*Stream)) (chunks []Chunk, oversized []int, err error) {
	s := NewStream(level, func(c Chunk) { chunks = append(chunks, c) }, func(row int) { oversized = append(oversized, row) })
	if setup != nil {
		setup(s)
	}
	for _, row := range rows {
		s.Add(row)
	}
	return chunks, oversized, s.Flush()
}

func TestStream_chunks(t *testing.T) {
	t.Run("keeps order and splits at row boundaries", func(t *testing.T) {
		rows := make([][]byte, 100)
		for i := range rows {
			rows[i] = []byte(`{"ID":"` + strconv.Itoa(i) + `"}`)
		}
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.MaxRows = 10 })
		require.NoError(t, err)
		require.Empty(t, oversized)
		require.Greater(t, len(chunks), 1)
		next := 0
		for _, c := range chunks {
			require.Equal(t, next, c.First)
			require.GreaterOrEqual(t, c.Last, c.First)
			lines := strings.Split(strings.TrimSuffix(string(decompress(t, c.Body)), "\n"), "\n")
			require.Len(t, lines, c.Last-c.First+1)
			require.Equal(t, string(rows[c.First]), lines[0])
			next = c.Last + 1
		}
		require.Equal(t, len(rows), next)
	})

	t.Run("closes a chunk before a row that might not fit, and skips rows too large on their own", func(t *testing.T) {
		big := []byte(`{"S":"` + rand.String(500) + `"}`)
		rows := [][]byte{[]byte(`{"ID":"1"}`), []byte(`{"S":"` + rand.String(120) + `"}`), big, []byte(`{"S":"` + rand.String(120) + `"}`), []byte(`{"ID":"5"}`)}
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.maxBodyBytes = 200 })
		require.NoError(t, err)
		require.Equal(t, []int{2}, oversized)
		var covered []int
		for _, ch := range chunks {
			require.LessOrEqual(t, len(ch.Body), 200)
			for i := ch.First; i <= ch.Last; i++ {
				covered = append(covered, i)
			}
		}
		require.Equal(t, []int{0, 1, 3, 4}, covered)
	})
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

// requireChunksCover checks that the chunks hold the rows, minus the oversized ones, whole and in order, and that no
// body exceeds maxBody.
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
		require.Equal(t, next, c.First, "chunks are contiguous and in order")
		require.LessOrEqual(t, len(c.Body), maxBody, "no body above the limit")
		var want bytes.Buffer
		for i := c.First; i <= c.Last; i++ {
			require.False(t, isOversized[i], "an oversized row is in no chunk")
			want.Write(rows[i])
			want.WriteByte('\n')
		}
		require.Equal(t, want.Bytes(), decompress(t, c.Body))
		next = c.Last + 1
	}
	for isOversized[next] {
		next++
	}
	require.Equal(t, len(rows), next, "every row is sent or oversized")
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
		var chunks []Chunk
		s := NewStream(DefaultCompressionLevel, func(ch Chunk) { chunks = append(chunks, ch) }, func(int) { t.Fatal("no row is oversized") })
		s.maxBodyBytes = maxBody
		for _, row := range rows {
			s.Add(row)
		}
		require.NoError(t, s.Flush())
		requireChunksCover(t, rows, chunks, nil, maxBody)
		require.Greater(t, len(chunks), 2)
		for _, ch := range chunks[:len(chunks)-1] {
			require.Greater(t, len(ch.Body), maxBody*97/100, "a full chunk")
		}
	})

	t.Run("a chunk holds at most MaxRows rows", func(t *testing.T) {
		rows := testRows(100, true, 4)
		chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, func(s *Stream) { s.MaxRows = 1 })
		require.NoError(t, err)
		require.Empty(t, oversized)
		require.Len(t, chunks, len(rows), "one row per chunk")
		requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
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

// TestStream_AddJSON checks that rows encoded into the stream are, byte for byte, what Marshal returns, with every JSON
// library jsonrs can be configured with: the HTML escaping, key order and number format of Marshal, a single newline
// after each row, and nothing left of a value that can't be encoded.
func TestStream_AddJSON(t *testing.T) {
	values := []any{
		map[string]any{"ID": "1", "EVENT": "clicked", "N": 1.5, "B": true, "NULL": nil},
		map[string]any{"HTML": "<script>alert('x') && 1 > 0</script>", "SEPARATORS": "a b c", "AMP": "&amp;"},
		map[string]any{"UNICODE": "héllo wörld 日本語 😀", "ESCAPES": "line\nbreak\ttab \"quoted\" back\\slash \x01", "INVALID_UTF8": "\xff\xfe"},
		map[string]any{"Z": 1.0, "A": 2.0, "M": 3.0, "a": 4.0, "_": 5.0, "10": 6.0, "9": 7.0}, // keys are sorted
		map[string]any{"BIG": 1e21, "SMALL": 1e-7, "NEG_ZERO": math.Copysign(0, -1), "MAX_SAFE": float64(1<<53 + 1), "FRACTION": 0.1, "INT": float64(42)},
		map[string]any{"NESTED": map[string]any{"b": []any{1.0, "two", nil, map[string]any{"c": false}}, "a": map[string]any{}}, "EMPTY": []any{}},
		map[string]any{"NUMBER": json.Number("12345678901234567890"), "RAW": json.RawMessage(`{"k":[1,2,{"x":"<y>"}]}`), "RAW_STRING": json.RawMessage(`"aé"`)},
		map[string]any{},
	}
	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.StdLib, jsonrs.JsoniterLib} {
		t.Run(lib, func(t *testing.T) {
			j := jsonrs.NewWithLibrary(lib)
			var want bytes.Buffer
			var rows int
			s := NewStream(DefaultCompressionLevel, func(c Chunk) {
				require.Equal(t, want.Bytes(), decompress(t, c.Body))
				require.Equal(t, rows-1, c.Last)
			}, func(int) { t.Fatal("no row is oversized") })
			s.jsonLib = j
			add := func(v any) {
				b, err := j.Marshal(v)
				require.NoError(t, err)
				want.Write(b)
				want.WriteByte('\n')
				require.NoError(t, s.AddJSON(v))
				rows++
			}
			for _, v := range values {
				add(v)
			}
			err := s.AddJSON(map[string]any{"ID": "nan", "REVENUE": math.NaN()})
			require.Error(t, err, "NaN can't be encoded")
			_, marshalErr := j.Marshal(map[string]any{"ID": "nan", "REVENUE": math.NaN()})
			require.Error(t, marshalErr, "as Marshal can't")
			for _, v := range values { // rows after one that failed are encoded as before, and numbered without a gap
				add(v)
			}
			require.NoError(t, s.Flush())
		})
	}
}

// bodyAt returns the single body the rows compress to at the given level.
func bodyAt(t *testing.T, rows [][]byte, level zstd.EncoderLevel) []byte {
	t.Helper()
	chunks, oversized, err := chunkAll(level, rows, nil)
	require.NoError(t, err)
	require.Empty(t, oversized)
	require.Len(t, chunks, 1)
	requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
	return chunks[0].Body
}

func TestCompressionLevel(t *testing.T) {
	rows := testRows(200, true, 8)
	for name, want := range map[string]zstd.EncoderLevel{
		"fastest": zstd.SpeedFastest, "default": zstd.SpeedDefault, "better": zstd.SpeedBetterCompression, "best": zstd.SpeedBestCompression,
	} {
		level, ok := CompressionLevel(name)
		require.True(t, ok, name)
		require.Equal(t, want, level, name)
	}
	for _, name := range []string{"fast", "", "FASTEST "} {
		_, ok := CompressionLevel(name)
		require.False(t, ok, "callers fall back to the default level: %q", name)
	}

	fastest := bodyAt(t, rows, zstd.SpeedFastest)
	require.Less(t, len(bodyAt(t, rows, zstd.SpeedBestCompression)), len(fastest), "a higher level compresses smaller")
	require.Equal(t, zstd.SpeedFastest, DefaultCompressionLevel)
	require.Equal(t, fastest, bodyAt(t, rows, 0), "no level compresses at the default one")
	require.Equal(t, fastest, bodyAt(t, rows, zstd.EncoderLevel(99)), "nor does an unknown one")
}

// testRows returns n NDJSON rows of about 1 KB: compressible ones, with the repetition of real events, or random ones,
// which zstd shrinks by about a quarter only, so that a full chunk of them must be split to fit a request.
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

func TestTokenExchangeRetries(t *testing.T) {
	exchange := func(t *testing.T, statuses ...int) (int32, error) {
		var calls atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := int(calls.Add(1))
			if n <= len(statuses) {
				w.WriteHeader(statuses[n-1])
				return
			}
			_, _ = io.WriteString(w, "tok")
		}))
		t.Cleanup(srv.Close)
		c := newClientOf(t, srv, Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: newTestKey(t)})
		_, err := c.tokens.Token(context.Background(), "ingest.example")
		return calls.Load(), err
	}

	t.Run("a 503 is retried", func(t *testing.T) {
		calls, err := exchange(t, http.StatusServiceUnavailable)
		require.NoError(t, err)
		require.EqualValues(t, 2, calls)
	})
	t.Run("a 400 isn't", func(t *testing.T) {
		calls, err := exchange(t, http.StatusBadRequest)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
		require.EqualValues(t, 1, calls)
	})
}

func TestHostnameDiscoveryRetries(t *testing.T) {
	var calls atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/streaming/hostname":
			if calls.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, strings.TrimPrefix(srv.URL, "https://"))
		case "/oauth/token":
			_, _ = io.WriteString(w, "tok")
		default:
			_, _ = io.WriteString(w, `{"channel_statuses":{}}`)
		}
	}))
	t.Cleanup(srv.Close)
	c := newClientOf(t, srv, Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: newTestKey(t)})
	_, err := c.BulkChannelStatus(context.Background(), testChannel.PipeRef, []string{testChannel.Channel})
	require.NoError(t, err, "a 503 on discovery is retried, as the token exchange is")
	require.EqualValues(t, 2, calls.Load())
}

func TestTruncateMessage(t *testing.T) {
	short := "table does not exist"
	require.Equal(t, short, TruncateMessage(short), "short messages are kept whole")

	long := strings.Repeat("a", maxErrorMessageBytes-1) + "é" // the cut splits é's two bytes
	require.Equal(t, strings.Repeat("a", maxErrorMessageBytes-1), TruncateMessage(long))

	invalidEarly := "a\xffb" + strings.Repeat("c", maxErrorMessageBytes)
	got := TruncateMessage(invalidEarly)
	require.True(t, utf8.ValidString(got))
	require.Equal(t, "ab"+strings.Repeat("c", maxErrorMessageBytes-3), got, "only the invalid byte is dropped, not what follows it")
}

func TestOpenChannelInProgress(t *testing.T) {
	ctx := context.Background()
	key := newTestKey(t)

	t.Run("retried as every call is", func(t *testing.T) {
		f := newFakeSnowflake(t, &key.PublicKey)
		f.openInProgress = 2
		res, err := newTestClient(t, f, key).OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		require.NotEmpty(t, res.NextContinuationToken)
		require.Equal(t, 3, f.opens)
	})
	t.Run("returned if it persists, for the caller to fail the jobs", func(t *testing.T) {
		f := newFakeSnowflake(t, &key.PublicKey)
		f.openInProgress = 100
		_, err := newTestClient(t, f, key).OpenChannel(ctx, testChannel)
		requireCode(t, err, CodeOpenChannelInProgress)
		require.Equal(t, 4, f.opens, "the 3 retries every call gets")
	})
}

func TestAppendRowsUncompressedLength(t *testing.T) {
	ctx := context.Background()
	key := newTestKey(t)
	f := newFakeSnowflake(t, &key.PublicKey)
	c := newTestClient(t, f, key)
	open, err := c.OpenChannel(ctx, testChannel)
	require.NoError(t, err)

	res, err := c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: open.NextContinuationToken, EndOffsetToken: "1", Body: bodyAt(t, [][]byte{[]byte(`{"a":1}`)}, DefaultCompressionLevel), RawBytes: 8})
	require.NoError(t, err)
	_, err = c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: res.NextContinuationToken, EndOffsetToken: "2", Body: bodyAt(t, [][]byte{[]byte(`{"a":2}`)}, DefaultCompressionLevel)})
	require.NoError(t, err)
	require.Equal(t, []string{"8", ""}, f.rawLengths, "sent when known")
}

func TestStream_rawBytes(t *testing.T) {
	rows := [][]byte{[]byte(`{"a":1}`), []byte(`{"bb":22}`)}
	chunks, oversized, err := chunkAll(DefaultCompressionLevel, rows, nil)
	require.NoError(t, err)
	require.Empty(t, oversized)
	require.Len(t, chunks, 1)
	require.Equal(t, len(rows[0])+len(rows[1])+2, chunks[0].RawBytes, "the rows and their newlines")
}

func TestChannelStatus_lastErrorTimestamp(t *testing.T) {
	var st ChannelStatus
	require.NoError(t, jsonrs.Unmarshal([]byte(`{"last_error_timestamp":1700000000000}`), &st))
	require.NotNil(t, st.LastErrorTimestampMs)
	require.EqualValues(t, 1700000000000, *st.LastErrorTimestampMs)
}
