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
	"net/url"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
	"weak"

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

// A fake Snowflake account and ingest host, and clients of it.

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
	return newClientOf(t, f.server.URL, Config{Account: "xy12345.us-east-1", User: "loader", Role: "LOADER_ROLE", PrivateKey: key})
}

// newClientOf returns a client of the fake account at accountURL, retrying quickly.
func newClientOf(t *testing.T, accountURL string, conf Config) *Client {
	t.Helper()
	c, err := New(conf, WithAccountURL(accountURL), WithIngestScheme("http"), WithRetries(3, time.Millisecond, 5*time.Millisecond))
	require.NoError(t, err)
	return c
}

// countingSnowflake is a minimal account and ingest host that counts hostname discoveries and token exchanges. Tokens
// are "tok-1", "tok-2", ... in order of exchange. Ingest calls answer an empty bulk channel status, or onIngest's
// status if set.
type countingSnowflake struct {
	server        *httptest.Server
	hostnameCalls atomic.Int32
	exchanges     atomic.Int32
	// hostnameStatus, if set, answers the next hostname discoveries with its status codes, one each.
	mu             sync.Mutex
	hostnameStatus []int
	// onIngest, if set, is called with each ingest call's token and returns the status code to answer.
	onIngest func(token string) int
}

func newCountingSnowflake(t *testing.T) *countingSnowflake {
	t.Helper()
	f := &countingSnowflake{}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *countingSnowflake) handle(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v2/streaming/hostname":
		f.hostnameCalls.Add(1)
		f.mu.Lock()
		var status int
		if len(f.hostnameStatus) > 0 {
			status, f.hostnameStatus = f.hostnameStatus[0], f.hostnameStatus[1:]
		}
		f.mu.Unlock()
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		_, _ = io.WriteString(w, strings.TrimPrefix(f.server.URL, "http://"))
	case "/oauth/token":
		_, _ = io.WriteString(w, "tok-"+strconv.Itoa(int(f.exchanges.Add(1))))
	default:
		status := http.StatusOK
		if f.onIngest != nil {
			status = f.onIngest(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		}
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = io.WriteString(w, `{"channel_statuses":{}}`)
		}
	}
}

func newCountingClient(t *testing.T, f *countingSnowflake) *Client {
	t.Helper()
	return newClientOf(t, f.server.URL, Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: newTestKey(t)})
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

// TestClient_concurrent401s has n requests refused with the same token, each 401 arriving only after the previous
// request was retried with a refreshed token: dropping the cached token on every 401 would exchange a new one each time.
func TestClient_concurrent401s(t *testing.T) {
	const (
		n       = 8
		timeout = 10 * time.Second // a regression fails the test rather than hanging it
	)
	var (
		arrived = make(chan struct{}, n)
		turn    = make(chan struct{})
		served  = make(chan struct{}, n)
		done    = make(chan struct{}) // releases the handlers still waiting for their turn when the test ends
	)
	f := newCountingSnowflake(t)
	t.Cleanup(func() { close(done) }) // before the server closes, which waits for its handlers
	f.onIngest = func(token string) int {
		if token == "tok-1" {
			arrived <- struct{}{}
			select {
			case <-turn:
			case <-done:
			}
			return http.StatusUnauthorized
		}
		served <- struct{}{}
		return http.StatusOK
	}
	receive := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(timeout):
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	c := newCountingClient(t, f)
	_, err := c.tokens.Token(context.Background(), "warm-up") // every request is first sent with tok-1
	require.NoError(t, err)

	errs := make(chan error, n)
	for range n {
		go func() {
			_, err := c.BulkChannelStatus(context.Background(), testChannel.PipeRef, []string{testChannel.Channel})
			errs <- err
		}()
	}
	for range n {
		receive(arrived, "every request to arrive with the first token")
	}
	for range n {
		select { // one 401 at a time...
		case turn <- struct{}{}:
		case <-time.After(timeout):
			t.Fatal("timed out waiting for a request to answer with a 401")
		}
		receive(served, "the request to succeed with the refreshed token") // ...each after the previous one succeeded
	}
	for range n {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case <-time.After(timeout):
			t.Fatal("timed out waiting for the requests to return")
		}
	}
	require.EqualValues(t, 2, f.exchanges.Load(), "tok-1, then a single refresh for every 401 on it")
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

func TestTokenSource_Invalidate(t *testing.T) {
	ctx := context.Background()
	f := newCountingSnowflake(t)
	ts := newCountingClient(t, f).tokens

	first, err := ts.Token(ctx, "host")
	require.NoError(t, err)
	require.Equal(t, "tok-1", first)

	ts.Invalidate(first)
	second, err := ts.Token(ctx, "host")
	require.NoError(t, err)
	require.Equal(t, "tok-2", second, "the rejected token is dropped")

	ts.Invalidate(first) // a late 401 on the token already replaced
	got, err := ts.Token(ctx, "host")
	require.NoError(t, err)
	require.Equal(t, "tok-2", got, "a token other than the rejected one is kept")

	ts.Invalidate("") // the refused request's token is unknown
	got, err = ts.Token(ctx, "host")
	require.NoError(t, err)
	require.Equal(t, "tok-3", got)
	require.EqualValues(t, 3, f.exchanges.Load())
}

// Chunker.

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

func TestChunker_ChunkRawBytes(t *testing.T) {
	require.Equal(t, 32<<20, NewChunker(32<<20).ChunkRawBytes(), "the ratio unknown: as large as allowed")
	require.Equal(t, int(maxRequestBodyBytes*splitMargin/0.25), NewChunker(32<<20, WithRatio(0.25)).ChunkRawBytes(), "what fills a request")
	require.Equal(t, 1<<20, NewChunker(1<<20, WithRatio(0.25)).ChunkRawBytes(), "within the limit")
	require.Equal(t, 1, NewChunker(0).ChunkRawBytes(), "never zero")
}

func TestStream(t *testing.T) {
	t.Run("splits poorly compressible rows to fit, in order", func(t *testing.T) {
		rows := benchRows(2000, false, 3) // about 2 MB, which compresses by a quarter only
		c := &Chunker{maxRawBytes: 1 << 20, maxBodyBytes: 20_000}
		chunks, oversized := c.Chunk(rows)
		require.Empty(t, oversized)
		requireChunksCover(t, rows, chunks, oversized, 20_000)
		total := 0
		for _, ch := range chunks {
			total += len(ch.Body)
		}
		require.Greater(t, total/len(chunks), 15_000, "cut where the measured ratio says the limit falls, chunks are nearly full")
	})

	t.Run("skips oversized rows among rows that must be split", func(t *testing.T) {
		rows := benchRows(600, false, 4)
		for i, at := range []int{0, 301, 599} {
			rows[at] = bytes.Join(benchRows(40, false, uint64(10+i)), []byte(",")) // 40 KB of random data: over the limit on its own
		}
		c := &Chunker{maxRawBytes: 256 << 10, maxBodyBytes: 20_000}
		chunks, oversized := c.Chunk(rows)
		require.Equal(t, []int{0, 301, 599}, oversized)
		requireChunksCover(t, rows, chunks, oversized, 20_000)
	})

	t.Run("compressible rows are cut only at the raw size, as Chunk does", func(t *testing.T) {
		rows := benchRows(5000, true, 6)
		c := NewChunker(256 << 10)
		var streamed []Chunk
		s := c.Stream(func(ch Chunk) { streamed = append(streamed, ch) }, func(int) { t.Fatal("no row is oversized") })
		for _, row := range rows {
			s.Add(bytes.Clone(row))
		}
		s.Flush()
		requireChunksCover(t, rows, streamed, nil, maxRequestBodyBytes)
		require.Greater(t, len(streamed), 1, "several chunks, so that the cuts are compared")
		for i, ch := range streamed {
			size := 0
			for r := ch.First; r <= ch.Last; r++ {
				size += len(rows[r]) + 1
			}
			require.LessOrEqual(t, size, 256<<10)
			if i < len(streamed)-1 {
				require.Greater(t, size+len(rows[ch.Last+1])+1, 256<<10, "a chunk takes every row that fits")
			}
		}

		chunked, oversized := c.Chunk(rows)
		require.Empty(t, oversized)
		bounds := func(chunks []Chunk) [][2]int {
			out := make([][2]int, 0, len(chunks))
			for _, ch := range chunks {
				out = append(out, [2]int{ch.First, ch.Last})
			}
			return out
		}
		require.Equal(t, bounds(chunked), bounds(streamed), "the same cuts as Chunk")
	})

	t.Run("chunks are cut to fill 90% of a request at the measured ratio; only the last is smaller", func(t *testing.T) {
		// Bodies of 1 MB rather than 4, for speed: each still spans enough zstd blocks for their ratio to be steady.
		const maxBody = 1_000_000
		for _, tc := range []struct {
			name         string
			rows         int
			compressible bool
		}{{"realistic rows", 30_000, true}, {"poorly compressible rows", 8000, false}} {
			t.Run(tc.name, func(t *testing.T) {
				rows := benchRows(tc.rows, tc.compressible, 9)
				c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: maxBody}
				var chunks []Chunk
				s := c.Stream(func(ch Chunk) { chunks = append(chunks, ch) }, func(int) { t.Fatal("no row is oversized") })
				for _, row := range rows {
					s.Add(row)
				}
				s.Flush()
				requireChunksCover(t, rows, chunks, nil, maxBody)
				require.Greater(t, len(chunks), 3)
				for _, ch := range chunks[:len(chunks)-1] {
					require.InDelta(t, splitMargin*maxBody, len(ch.Body), 0.06*maxBody, "a full chunk")
				}
				require.Equal(t, len(chunks)+1, s.compressions, "each chunk is compressed once, after the ratio is measured on the first rows")
			})
		}
	})

	t.Run("a ratio known from earlier rows cuts the first chunk to fit, and the ratio measured is kept for the next rows", func(t *testing.T) {
		const maxBody = 1_000_000
		rows := benchRows(12_000, false, 10)
		c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: maxBody}
		var emitted []Chunk
		first := c.Stream(func(ch Chunk) { emitted = append(emitted, ch) }, func(int) {})
		for _, row := range rows[:6000] {
			first.Add(row)
		}
		first.Flush()
		ratio := first.Ratio()
		// Compared with the ratios the full chunks were sent at, rather than a fixed value: those depend on the zstd version.
		chunkRatio := func(ch Chunk) float64 {
			raw := 0
			for _, row := range rows[ch.First : ch.Last+1] {
				raw += len(row) + 1
			}
			return float64(len(ch.Body)) / float64(raw)
		}
		require.Greater(t, len(emitted), 2)
		full, last := emitted[:len(emitted)-1], emitted[len(emitted)-1]
		lo, hi := chunkRatio(full[0]), chunkRatio(full[0])
		for _, ch := range full {
			lo, hi = min(lo, chunkRatio(ch)), max(hi, chunkRatio(ch))
		}
		require.InDelta(t, (lo+hi)/2, ratio, (hi-lo)/2+0.01, "the ratio of the full chunks")
		require.Less(t, len(last.Body), maxBody/2, "and not that of the smaller last one")

		seeded := NewChunker(32<<20, WithRatio(ratio))
		seeded.maxBodyBytes = maxBody
		var chunks []Chunk
		s := seeded.Stream(func(ch Chunk) { chunks = append(chunks, ch) }, func(int) {})
		for _, row := range rows[6000:] {
			s.Add(row)
		}
		s.Flush()
		require.InDelta(t, splitMargin*maxBody, len(chunks[0].Body), 0.06*maxBody, "the first chunk is full")
		require.Equal(t, len(chunks), s.compressions, "no rows are compressed to measure their ratio, or more than fit")
	})

	t.Run("rows too large for any request are oversized, however the chunks are cut", func(t *testing.T) {
		rows := benchRows(300, false, 11)
		rows[120] = bytes.Join(benchRows(300, false, 12), []byte(",")) // about 300 KB of random data
		c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: 100_000}
		chunks, oversized := c.Chunk(rows)
		require.Equal(t, []int{120}, oversized)
		requireChunksCover(t, rows, chunks, oversized, 100_000)
	})

	t.Run("bodies handed back for reuse don't change the chunks that follow", func(t *testing.T) {
		rows := benchRows(100, true, 7)
		c := NewChunker(8 << 10)
		var chunks []Chunk
		s := c.Stream(func(ch Chunk) {
			chunks = append(chunks, Chunk{Body: bytes.Clone(ch.Body), First: ch.First, Last: ch.Last})
			ReleaseBody(ch.Body)
		}, func(int) {})
		for _, row := range rows {
			s.Add(row)
		}
		s.Flush()
		require.Greater(t, len(chunks), 5)
		requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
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
			s := NewChunker(1<<20).Stream(func(c Chunk) {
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
			s.Flush()
		})
	}
}

// TestEncoderFor checks that only the encoder of the level and concurrency last asked for is kept.
func TestEncoderFor(t *testing.T) {
	maxProcs := runtime.GOMAXPROCS(0)
	weakFastest := func() weak.Pointer[zstd.Encoder] {
		fastest := encoderFor(zstd.SpeedFastest, 1)
		require.Same(t, fastest, encoderFor(zstd.SpeedFastest, 1), "shared")
		require.Same(t, fastest, encoderFor(zstd.EncoderLevel(99), 1), "an unknown level is the default one")
		return weak.Make(fastest)
	}()
	better := encoderFor(zstd.SpeedBetterCompression, 1)
	require.Equal(t, zstd.SpeedBetterCompression, sharedEncoder.level)
	runtime.GC()
	require.Nil(t, weakFastest.Value(), "the encoder of the former level is freed once unused")

	require.NotSame(t, better, encoderFor(zstd.SpeedBetterCompression, 2), "a new concurrency is a new encoder")
	encoderFor(zstd.SpeedFastest, 0)
	require.Equal(t, min(DefaultEncoderConcurrency, maxProcs), sharedEncoder.concurrency, "0 is the default concurrency")
	encoderFor(zstd.SpeedFastest, maxProcs+10)
	require.Equal(t, maxProcs, sharedEncoder.concurrency, "never more than GOMAXPROCS")
}

// TestReleaseBody checks that a released body is reused only once every request reading it closed it.
func TestReleaseBody(t *testing.T) {
	var released [][]byte
	defer func(put func([]byte)) { putBody = put }(putBody)
	putBody = func(b []byte) { released = append(released, b) }

	t.Run("released while read: reused once the last reader closes", func(t *testing.T) {
		released = nil
		body := []byte("body")
		first, retry := newBodyReader(body), newBodyReader(body)
		ReleaseBody(body)
		require.Empty(t, released)
		require.NoError(t, first.Close())
		require.NoError(t, first.Close(), "closing twice counts once")
		require.Empty(t, released)
		require.NoError(t, retry.Close())
		require.Equal(t, [][]byte{body}, released)
		_, tracked := bodiesInFlight.Load(&body[0])
		require.False(t, tracked)
	})
	t.Run("released once its readers closed: reused at once", func(t *testing.T) {
		released = nil
		body := []byte("body")
		r := newBodyReader(body)
		read, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, body, read)
		require.NoError(t, r.Close())
		require.Empty(t, released, "not released before the caller is done with it")
		ReleaseBody(body)
		require.Equal(t, [][]byte{body}, released)
	})
	t.Run("never read", func(t *testing.T) {
		released = nil
		body := []byte("body")
		ReleaseBody(body)
		require.Equal(t, [][]byte{body}, released)
	})
}

// bodyAt returns the single body the rows compress to at the given options.
func bodyAt(t *testing.T, rows [][]byte, opts ...ChunkerOpt) []byte {
	t.Helper()
	chunks, oversized := NewChunker(1<<20, opts...).Chunk(rows)
	require.Empty(t, oversized)
	require.Len(t, chunks, 1)
	requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
	return chunks[0].Body
}

func TestCompressionLevel(t *testing.T) {
	rows := benchRows(200, true, 8)
	for _, tc := range []struct {
		name string
		want zstd.EncoderLevel
	}{
		{name: "fastest", want: zstd.SpeedFastest},
		{name: "default", want: zstd.SpeedDefault},
		{name: "better", want: zstd.SpeedBetterCompression},
		{name: "best", want: zstd.SpeedBestCompression},
	} {
		t.Run(tc.name+" is a level chunks are compressed at", func(t *testing.T) {
			level, ok := CompressionLevel(tc.name)
			require.True(t, ok)
			require.Equal(t, tc.want, level)
			require.NotEmpty(t, bodyAt(t, rows, WithCompressionLevel(level)), "the body decompresses to the rows")
		})
	}
	for _, name := range []string{"fast", "", "FASTEST ", "3"} {
		t.Run("invalid name "+strconv.Quote(name), func(t *testing.T) {
			_, ok := CompressionLevel(name)
			require.False(t, ok, "callers fall back to the default level")
		})
	}
	t.Run("a higher level compresses smaller", func(t *testing.T) {
		fastest := bodyAt(t, rows, WithCompressionLevel(zstd.SpeedFastest))
		best := bodyAt(t, rows, WithCompressionLevel(zstd.SpeedBestCompression))
		require.Less(t, len(best), len(fastest))
	})
	t.Run("no level, or an unknown one, compresses at the default level", func(t *testing.T) {
		require.Equal(t, zstd.SpeedFastest, DefaultCompressionLevel)
		want := bodyAt(t, rows, WithCompressionLevel(DefaultCompressionLevel))
		require.Equal(t, want, bodyAt(t, rows))
		require.Equal(t, want, bodyAt(t, rows, WithCompressionLevel(zstd.EncoderLevel(99))))
	})
}

// benchRows returns n NDJSON rows of about 1 KB: compressible ones, with the repetition of real events, or random ones,
// which zstd shrinks by about a quarter only, so that a full chunk of them must be split to fit a request.
func benchRows(n int, compressible bool, seed uint64) [][]byte {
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

// BenchmarkChunk measures chunking and compressing 50,000 rows of about 1 KB, at most 16 MB uncompressed per chunk.
func BenchmarkChunk(b *testing.B) {
	for _, tc := range []struct {
		name         string
		compressible bool
	}{{"realistic_50k_rows", true}, {"incompressible_50k_rows", false}} {
		b.Run(tc.name, func(b *testing.B) {
			rows := benchRows(50_000, tc.compressible, 1)
			c := NewChunker(16 << 20)
			b.ReportAllocs()
			var chunks int
			for b.Loop() {
				got, _ := c.Chunk(rows)
				chunks = len(got)
			}
			b.ReportMetric(float64(chunks), "chunks")
		})
	}
}

func heapObjects() int64 {
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64())
}

// gcTwice frees what is unreachable, sync.Pool contents included: a pool keeps them across one GC, in its victim cache.
func gcTwice() {
	runtime.GC()
	runtime.GC()
}

// BenchmarkEncoderRetained measures the memory the package's shared zstd encoders keep for good once 8 tables, the
// default SnowpipeStreaming.HP.uploadConcurrency, were chunked in parallel, a few chunks each: what compressing costs a
// pod even when idle. The encoders are shared by the process, so only the first run of a process sees them created:
// run it alone, with -count=1, once per process.
func BenchmarkEncoderRetained(b *testing.B) {
	rows := benchRows(40_000, true, 1) // about 36 MB: several chunks per table
	gcTwice()
	before := heapObjects()
	for b.Loop() {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				s := NewChunker(16<<20).Stream(func(c Chunk) { ReleaseBody(c.Body) }, func(int) {})
				for _, row := range rows {
					s.Add(row)
				}
				s.Flush()
			})
		}
		wg.Wait()
	}
	gcTwice()
	b.ReportMetric(float64(heapObjects()-before)/(1<<20), "retained-MB")
	runtime.KeepAlive(rows)
}

// BenchmarkEncoderConcurrency compares zstd encoder concurrencies when 8 tables, the default
// SnowpipeStreaming.HP.uploadConcurrency, each compress a full chunk (about 3.6 MB compressed) at the same time: the
// time it takes, and the memory the encoder keeps for good once done. Each slot an encoder runs a compression in keeps
// its window's history, about 8 MB at the fastest level, and an encoder hands out its slots in turn, so even one
// compression at a time ends up using them all.
func BenchmarkEncoderConcurrency(b *testing.B) {
	raw := bytes.Join(benchRows(28_000, true, 1), []byte("\n"))
	for _, n := range []int{1, 2, 4, 8, runtime.GOMAXPROCS(0)} {
		b.Run(fmt.Sprintf("concurrency=%d", n), func(b *testing.B) {
			gcTwice()
			before := heapObjects()
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(n))
			if err != nil {
				b.Fatal(err)
			}
			dsts := make([][]byte, 8)
			b.SetBytes(int64(len(raw) * len(dsts)))
			for b.Loop() {
				var wg sync.WaitGroup
				for i := range dsts {
					wg.Go(func() { dsts[i] = enc.EncodeAll(raw, dsts[i][:0]) })
				}
				wg.Wait()
			}
			b.ReportMetric(float64(len(dsts[0]))/(1<<20), "chunk-MB")
			dsts = nil
			gcTwice()
			b.ReportMetric(float64(heapObjects()-before)/(1<<20), "retained-MB")
			runtime.KeepAlive(enc)
		})
	}
}
