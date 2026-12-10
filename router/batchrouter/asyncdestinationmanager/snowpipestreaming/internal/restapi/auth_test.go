package restapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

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
	c, err := New(
		Config{Account: "xy12345.us-east-1", User: "loader", PrivateKey: newTestKey(t)},
		WithAccountURL(f.server.URL),
		WithIngestScheme("http"),
		WithRetries(3, time.Millisecond, 5*time.Millisecond),
	)
	require.NoError(t, err)
	return c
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
