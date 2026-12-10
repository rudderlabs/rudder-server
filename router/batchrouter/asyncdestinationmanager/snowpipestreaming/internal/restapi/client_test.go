package restapi

import (
	"context"
	"crypto"
	cryptorand "crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/hashicorp/go-retryablehttp"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/youmark/pkcs8"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/testhelper/rand"
)

// fakeSnowflake is an in-memory Snowflake account and ingest host, faithful to the behaviour verified against
// a real account: a hostname endpoint, a token exchange, and channels with continuation tokens.
type fakeSnowflake struct {
	t      *testing.T
	server *httptest.Server
	key    *rsa.PublicKey

	mu             sync.Mutex
	tokensIssued   int
	tokenExpiresIn time.Duration
	failNext       []int // status codes to answer before handling the next ingest call
	rejectToken    bool  // answer the next ingest call with 401
	requestIDs     []string
	appendBodies   [][]byte
	channels       map[string]*fakeChannel
	lastScope      string
	ingestHost     string // the ingest host the hostname endpoint returns; this server's own if empty
}

type fakeChannel struct {
	seq       int
	rowSeq    int
	committed *string
}

func newFakeSnowflake(t *testing.T, key *rsa.PublicKey) *fakeSnowflake {
	f := &fakeSnowflake{t: t, key: key, channels: map[string]*fakeChannel{}, tokenExpiresIn: time.Hour}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeSnowflake) host() string { return strings.TrimPrefix(f.server.URL, "http://") }

func (f *fakeSnowflake) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch r.URL.Path {
	case "/v2/streaming/hostname":
		require.Equal(f.t, "KEYPAIR_JWT", r.Header.Get(headerSnowflakeAuthorizationToken))
		f.verifyKeyPairJWT(r)
		host := f.host()
		if f.ingestHost != "" {
			host = f.ingestHost
		}
		_, _ = io.WriteString(w, host)
		return
	case "/oauth/token":
		f.verifyKeyPairJWT(r)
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

func (f *fakeSnowflake) verifyKeyPairJWT(r *http.Request) {
	signed := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(signed, claims, func(*jwt.Token) (any, error) { return f.key, nil })
	require.NoError(f.t, err)
	require.Equal(f.t, "XY12345.LOADER", claims["sub"])
	require.True(f.t, strings.HasPrefix(claims["iss"].(string), "XY12345.LOADER.SHA256:"))
}

func newTestKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(cryptorand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func newTestClient(t *testing.T, f *fakeSnowflake, key *rsa.PrivateKey) *Client {
	t.Helper()
	c, err := New(
		Config{Account: "xy12345.us-east-1", User: "loader", Role: "LOADER_ROLE", PrivateKey: key},
		WithAccountURL(f.server.URL),
		WithIngestScheme("http"),
		WithRetries(3, time.Millisecond, 5*time.Millisecond),
	)
	require.NoError(t, err)
	return c
}

// lateBodyTransport answers the requests to host at once, and reads and closes their body only afterwards, once told
// to, as an http.RoundTripper may: "RoundTrip must always close the body, including on errors, but depending on the
// implementation may do so in a separate goroutine even after RoundTrip returns." net/http does so when a server
// answers before it read the whole body. Other requests go to next.
type lateBodyTransport struct {
	next http.RoundTripper
	host string
	read chan struct{} // closed to let the bodies be read
	wg   sync.WaitGroup
}

func (l *lateBodyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != l.host {
		return l.next.RoundTrip(req)
	}
	l.wg.Go(func() {
		<-l.read
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	})
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{contentTypeJSON}},
		Body:       io.NopCloser(strings.NewReader(`{"next_continuation_token":"late"}`)),
		Request:    req,
	}, nil
}

var testChannel = ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", "TRACKS"), Channel: "dest-1-rudder-0"}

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
		require.Equal(t, f.host()+" session:role:LOADER_ROLE", f.lastScope, "the role is part of the token scope")

		chunks, oversized := NewChunker(1024).Chunk([][]byte{[]byte(`{"ID":"1"}`), []byte(`{"ID":"2"}`)})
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

	t.Run("missing table is a typed error and not retried", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)

		_, err := c.OpenChannel(ctx, ChannelRef{PipeRef: DefaultPipe("DB", "SCHEMA", "MISSING"), Channel: "c"})
		require.Error(t, err)
		require.True(t, HasCode(err, CodeTableDoesNotExist))
		require.Len(t, f.requestIDs, 1)
		apiErr, ok := errors.AsType[*APIError](err)
		require.True(t, ok, err)
		require.Equal(t, f.requestIDs[0], apiErr.RequestID, "the error carries the request id it was sent with")
		require.Contains(t, err.Error(), "request id "+f.requestIDs[0])
	})

	t.Run("retryable errors are retried with the same request id", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)
		f.failNext = []int{http.StatusServiceUnavailable, http.StatusTooManyRequests}

		_, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)
		require.Len(t, f.requestIDs, 3)
		require.Equal(t, f.requestIDs[0], f.requestIDs[2])
	})

	t.Run("retries are bounded", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)
		f.failNext = []int{500, 500, 500, 500, 500}

		_, err := c.OpenChannel(ctx, testChannel)
		apiErr, ok := errors.AsType[*APIError](err)
		require.True(t, ok, err)
		require.Equal(t, http.StatusInternalServerError, apiErr.StatusCode)
		require.Len(t, f.requestIDs, 4, "one attempt and three retries")
	})

	t.Run("a 401 refreshes the token once", func(t *testing.T) {
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		c := newTestClient(t, f, key)
		_, err := c.OpenChannel(ctx, testChannel)
		require.NoError(t, err)

		f.rejectToken = true
		_, err = c.BulkChannelStatus(ctx, testChannel.PipeRef, []string{testChannel.Channel})
		require.NoError(t, err)
		require.Equal(t, 2, f.tokensIssued)
	})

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
		require.True(t, HasCode(err, CodeRequestBodyTooLarge))
		require.Empty(t, f.requestIDs)
	})

	t.Run("a body still read once its append returned is reused only once closed", func(t *testing.T) {
		// Reusing a body that a request still reads races with it: the body is overwritten when released, for -race to
		// tell if it is before the request is done with it.
		key := newTestKey(t)
		f := newFakeSnowflake(t, &key.PublicKey)
		f.ingestHost = "ingest.example.com"
		transport := &lateBodyTransport{next: http.DefaultTransport, host: f.ingestHost, read: make(chan struct{})}
		c, err := New(
			Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: key},
			WithAccountURL(f.server.URL),
			WithIngestScheme("http"),
			WithHTTPClient(&http.Client{Transport: transport, Timeout: time.Minute}),
		)
		require.NoError(t, err)

		released := make(chan []byte, 1)
		defer func(put func([]byte)) { putBody = put }(putBody)
		putBody = func(b []byte) {
			clear(b) // as the next chunk compressed into it would
			released <- b
		}
		body := []byte(strings.Repeat("0123456789", 100_000))
		res, err := c.AppendRows(ctx, testChannel, AppendRowsRequest{ContinuationToken: "0_1", Body: body})
		require.NoError(t, err)
		require.Equal(t, "late", res.NextContinuationToken)
		ReleaseBody(body)
		select {
		case <-released:
			t.Fatal("the body was reused while the request may still read it")
		default:
		}
		close(transport.read)
		select {
		case got := <-released:
			require.Same(t, &body[0], &got[0])
		case <-time.After(30 * time.Second):
			t.Fatal("the body is reused once the request closed it")
		}
		transport.wg.Wait()
		_, tracked := bodiesInFlight.Load(&body[0])
		require.False(t, tracked)
	})

	t.Run("names are escaped in paths", func(t *testing.T) {
		ref := ChannelRef{PipeRef: DefaultPipe("DB", "MY SCHEMA", "T/1"), Channel: "a b"}
		require.Equal(t, "T%2F1-STREAMING", url.PathEscape(ref.Pipe))
	})
}

func TestClient_host(t *testing.T) {
	ctx := context.Background()
	status := func(c *Client) error {
		_, err := c.BulkChannelStatus(ctx, testChannel.PipeRef, []string{testChannel.Channel})
		return err
	}

	t.Run("discovered once, then cached, even with concurrent callers", func(t *testing.T) {
		f := newCountingSnowflake(t)
		c := newCountingClient(t, f)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { assert.NoError(t, status(c)) })
		}
		wg.Wait()
		require.NoError(t, status(c))
		require.EqualValues(t, 1, f.hostnameCalls.Load())
	})

	t.Run("a failed discovery isn't cached: the next call discovers it again", func(t *testing.T) {
		f := newCountingSnowflake(t)
		f.hostnameStatus = []int{http.StatusServiceUnavailable}
		c := newCountingClient(t, f)

		err := status(c)
		require.ErrorContains(t, err, "discovering ingest host")
		require.NoError(t, status(c))
		require.NoError(t, status(c))
		require.EqualValues(t, 2, f.hostnameCalls.Load(), "one failed discovery, one that succeeded and is kept")
	})

	t.Run("underscores in the hostname become dashes", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"hostname":"xy_12345.ingest.example"}`)
		}))
		t.Cleanup(srv.Close)
		c, err := New(Config{Account: "xy12345", User: "loader", PrivateKey: newTestKey(t)}, WithAccountURL(srv.URL))
		require.NoError(t, err)
		host, err := c.host(ctx)
		require.NoError(t, err)
		require.Equal(t, "xy-12345.ingest.example", host)
	})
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

	for name, pemContent := range map[string]string{
		"pkcs8":                     encode("PRIVATE KEY", pkcs8DER),
		"triple-des (HP SDK fails)": encrypt(pkcs8.TripleDESCBC, crypto.SHA256),
		"aes-256 sha-256":           encrypt(pkcs8.AES256CBC, crypto.SHA256),
		"aes-256 sha-1":             encrypt(pkcs8.AES256CBC, crypto.SHA1),
	} {
		t.Run(name, func(t *testing.T) {
			passphrase := ""
			if strings.Contains(pemContent, "ENCRYPTED") {
				passphrase = "secret"
			}
			parsed, err := ParsePrivateKey(pemContent, passphrase)
			require.NoError(t, err)
			require.True(t, key.Equal(parsed))
		})
	}

	t.Run("wrong passphrase", func(t *testing.T) {
		_, err := ParsePrivateKey(encrypt(pkcs8.AES256CBC, crypto.SHA256), "wrong")
		require.Error(t, err)
	})
	t.Run("missing passphrase", func(t *testing.T) {
		_, err := ParsePrivateKey(encrypt(pkcs8.AES256CBC, crypto.SHA256), "")
		require.Error(t, err)
	})
	t.Run("PKCS#1, which the SQL connection rejects too", func(t *testing.T) {
		_, err := ParsePrivateKey(encode("RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key)), "")
		require.Error(t, err)
	})
	t.Run("not a PEM", func(t *testing.T) {
		_, err := ParsePrivateKey("garbage", "")
		require.Error(t, err)
	})
}

func TestChunker(t *testing.T) {
	t.Run("keeps order and splits at row boundaries", func(t *testing.T) {
		rows := make([][]byte, 100)
		for i := range rows {
			rows[i] = []byte(`{"ID":"` + strconv.Itoa(i) + `"}`)
		}
		chunks, oversized := NewChunker(100).Chunk(rows)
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

	t.Run("halves chunks that compress above the limit and skips rows too large on their own", func(t *testing.T) {
		c := &Chunker{maxRawBytes: 1 << 20, maxBodyBytes: 200}
		big := []byte(`{"S":"` + rand.String(500) + `"}`)
		rows := [][]byte{[]byte(`{"ID":"1"}`), []byte(`{"S":"` + rand.String(120) + `"}`), big, []byte(`{"S":"` + rand.String(120) + `"}`), []byte(`{"ID":"5"}`)}
		chunks, oversized := c.Chunk(rows)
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

// TestErrorHandlingFollowsSnowflakeDocs pins the retry rules of Snowflake's high-performance error-handling page.
func TestErrorHandlingFollowsSnowflakeDocs(t *testing.T) {
	retryable := func(status int, body string) bool { return newAPIError(status, []byte(body)).retryable() }

	t.Run("5xx, 429, 408 and 499 are retried", func(t *testing.T) {
		for _, status := range []int{500, 502, 503, 429, 408, 499} {
			require.True(t, retryable(status, `{"code":"X","message":"m"}`), status)
		}
	})
	t.Run("a 404 is retried only when it carries neither a code nor a message", func(t *testing.T) {
		require.True(t, retryable(404, `<html>not found</html>`), "HTML")
		require.True(t, retryable(404, `{"code":"","message":""}`), "empty JSON error")
		require.False(t, retryable(404, `{"code":"","message":"channel not found"}`), "a message: an answer from the API")
		require.False(t, retryable(404, `{"code":"ERR_X","message":"m"}`))
	})
	t.Run("an open still in progress is retried; other 409s aren't", func(t *testing.T) {
		require.True(t, retryable(409, `{"code":"ERR_OPEN_CHANNEL_IN_PROGRESS","message":"m"}`))
		require.False(t, retryable(409, `{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA","message":"m"}`))
	})
	t.Run("other 4xx, including 403, aren't retried", func(t *testing.T) {
		for _, status := range []int{400, 403, 413} {
			require.False(t, retryable(status, `{"code":"X","message":"m"}`), status)
		}
	})
	t.Run("errors carry identifiers only: Snowflake's message, truncated, is kept apart for debug logs", func(t *testing.T) {
		html := newAPIError(http.StatusBadGateway, []byte(`<html><body>proxy error, upstream 10.0.0.1</body></html>`))
		require.Empty(t, html.Message)
		require.Equal(t, "snowflake responded with status 502", html.Error())

		unknownJSON := newAPIError(http.StatusNotFound, []byte(`{"detail":"something else"}`))
		require.Empty(t, unknownJSON.Message)
		require.True(t, unknownJSON.retryable(), "still unstructured")

		structured := newAPIError(http.StatusBadRequest, []byte(`{"code":"ERR_X","message":"row 3: value 'jane@example.com' is not a NUMBER","debug":"internal"}`))
		require.Equal(t, "ERR_X", structured.Code)
		require.Equal(t, "row 3: value 'jane@example.com' is not a NUMBER", structured.Message, "kept for debug logs")
		structured.RequestID = "req-1"
		require.Equal(t, "snowflake responded with status 400, code ERR_X, request id req-1", structured.Error())
		require.NotContains(t, fmt.Errorf("appending rows: %w", structured).Error(), "jane@example.com",
			"the message can quote rejected values: never in the error, which becomes the jobs' error")

		long := newAPIError(http.StatusBadRequest, []byte(`{"code":"ERR_X","message":"`+strings.Repeat("é", maxErrorMessageBytes)+`"}`))
		require.LessOrEqual(t, len(long.Message), maxErrorMessageBytes)
		require.True(t, utf8.ValidString(long.Message), "cut on a rune boundary")
		require.NotEmpty(t, long.Message)
	})
	t.Run("the body limit is 4 MB, not 4 MiB", func(t *testing.T) {
		require.Equal(t, 4_000_000, maxRequestBodyBytes)
	})
	t.Run("backoff adds up to half again as jitter, and honours Retry-After", func(t *testing.T) {
		minWait, maxWait := 100*time.Millisecond, 10*time.Second
		base := retryablehttp.DefaultBackoff(minWait, maxWait, 3, nil)
		for range 100 {
			wait := jitteredBackoff(minWait, maxWait, 3, nil)
			require.GreaterOrEqual(t, wait, base)
			require.LessOrEqual(t, wait, base+base/2+1)
		}
		resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": []string{"7"}}}
		require.GreaterOrEqual(t, jitteredBackoff(minWait, maxWait, 0, resp), 7*time.Second)
	})
}
