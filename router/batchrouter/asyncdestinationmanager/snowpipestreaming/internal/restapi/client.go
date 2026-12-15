// Package restapi is a Snowpipe Streaming HP REST client; callers keep one append in flight per channel.
package restapi

import (
	"bytes"
	"context"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/go-retryablehttp"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/httputil"
)

type Config struct {
	Account    string
	User       string
	Role       string
	PrivateKey *rsa.PrivateKey
}

type Opt func(*Client)

func WithHTTPClient(httpClient *http.Client) Opt {
	return func(c *Client) {
		c.httpClient = httpClient
	}
}

func WithAccountURL(accountURL string) Opt {
	return func(c *Client) {
		c.accountURL = strings.TrimSuffix(accountURL, "/")
	}
}

func WithRetries(maxRetries int, minWait, maxWait time.Duration) Opt {
	return func(c *Client) {
		c.maxRetries = maxRetries
		c.minWait = minWait
		c.maxWait = maxWait
	}
}

type Client struct {
	httpClient *http.Client
	ingest     *retryablehttp.Client // retried; a 401 or 403 refreshes the token first
	bootstrap  *http.Client          // host discovery and token exchange: signed with the JWT, so a 401 or 403 isn't retried
	accountURL string
	maxRetries int
	minWait    time.Duration
	maxWait    time.Duration

	tokens *tokenSource

	hostMu     sync.Mutex
	ingestHost string // discovered lazily, then cached
}

const (
	DefaultMaxRetries     = 5 // our choice, far under the documented 1-hour cap: the next batch retries failed jobs
	DefaultMinRetryWait   = 100 * time.Millisecond
	DefaultMaxRetryWait   = 10 * time.Second
	defaultRequestTimeout = time.Minute
)

func New(conf Config, opts ...Opt) (*Client, error) {
	if conf.Account == "" || conf.User == "" || conf.PrivateKey == nil {
		return nil, errors.New("creating snowpipe streaming client: account, user and private key are required")
	}
	c := &Client{
		accountURL: "https://" + conf.Account + ".snowflakecomputing.com",
		maxRetries: DefaultMaxRetries,
		minWait:    DefaultMinRetryWait,
		maxWait:    DefaultMaxRetryWait,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{Timeout: defaultRequestTimeout}
	}
	c.ingest = c.retrying(c.checkRetry, c.authorize) // a retry after a 401 or 403 carries the refreshed token
	c.bootstrap = c.retrying(retryPolicy, nil).StandardClient()
	tokens, err := newTokenSource(conf, c.accountURL, c.bootstrap)
	if err != nil {
		return nil, fmt.Errorf("creating snowpipe streaming client: %w", err)
	}
	c.tokens = tokens
	return c, nil
}

func (c *Client) retrying(check retryablehttp.CheckRetry, prepare retryablehttp.PrepareRetry) *retryablehttp.Client {
	return &retryablehttp.Client{
		HTTPClient:   c.httpClient,
		RetryWaitMin: c.minWait,
		RetryWaitMax: c.maxWait,
		RetryMax:     c.maxRetries,
		CheckRetry:   check,
		Backoff:      jitteredBackoff,
		PrepareRetry: prepare,
		ErrorHandler: retryablehttp.PassthroughErrorHandler,
	}
}

// Snowflake asks for exponential backoff with jitter: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func jitteredBackoff(minWait, maxWait time.Duration, attempt int, resp *http.Response) time.Duration {
	wait := retryablehttp.DefaultBackoff(minWait, maxWait, attempt, resp)
	if wait <= 1 {
		return wait
	}
	return wait + rand.N(wait/2) //nolint:gosec // jitter, not security
}

// Reopening discards uncommitted rows; no offset token is sent, as it would overwrite the committed offset.
func (c *Client) OpenChannel(ctx context.Context, ref ChannelRef) (*OpenChannelResponse, error) {
	body, err := c.call(ctx, request{
		method:      http.MethodPut,
		path:        "/v2/streaming" + channelPath(ref),
		body:        []byte("{}"),
		contentType: contentTypeJSON,
	})
	if err != nil {
		return nil, fmt.Errorf("opening channel %s on pipe %s: %w", ref.Channel, ref.Pipe, err)
	}
	var res OpenChannelResponse
	if err := jsonrs.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("decoding open channel response: %w", err)
	}
	if res.NextContinuationToken == "" {
		return nil, errors.New("decoding open channel response: missing continuation token")
	}
	return &res, nil
}

// Without the ingest API: a failure is about the account, key, user or role, never a table.
func (c *Client) Authenticate(ctx context.Context) error {
	host, err := c.host(ctx)
	if err != nil {
		return err
	}
	if _, err := c.tokens.Token(ctx, host); err != nil {
		return fmt.Errorf("getting token: %w", err)
	}
	return nil
}

// Retries reuse the continuation token, by which Snowflake validates the request sequence: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-channels#roles-of-offsettoken-and-continuationtoken
func (c *Client) AppendRows(ctx context.Context, ref ChannelRef, req AppendRowsRequest) (*AppendRowsResponse, error) {
	path := "/v2/streaming/data" + channelPath(ref) + "/rows"
	query := url.Values{}
	query.Set("continuationToken", req.ContinuationToken)
	if req.StartOffsetToken != "" {
		query.Set("startOffsetToken", req.StartOffsetToken)
	}
	if req.EndOffsetToken != "" {
		query.Set("endOffsetToken", req.EndOffsetToken)
	}
	body, err := c.call(ctx, request{
		method:          http.MethodPost,
		path:            path,
		query:           query,
		body:            req.Body,
		contentType:     contentTypeNDJSON,
		contentEncoding: "zstd",
		rawBytes:        req.RawBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("appending rows to channel %s on pipe %s: %w", ref.Channel, ref.Pipe, err)
	}
	var res AppendRowsResponse
	if err := jsonrs.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("decoding append rows response: %w", err)
	}
	if res.NextContinuationToken == "" {
		return nil, errors.New("decoding append rows response: missing continuation token")
	}
	return &res, nil
}

func (c *Client) BulkChannelStatus(ctx context.Context, pipe PipeRef, channelNames []string) (map[string]ChannelStatus, error) {
	path := "/v2/streaming" + pipePath(pipe) + ":bulk-channel-status"
	reqBody, err := jsonrs.Marshal(bulkChannelStatusRequest{ChannelNames: channelNames})
	if err != nil {
		return nil, fmt.Errorf("marshalling bulk channel status request: %w", err)
	}
	body, err := c.call(ctx, request{method: http.MethodPost, path: path, body: reqBody, contentType: contentTypeJSON})
	if err != nil {
		return nil, fmt.Errorf("getting bulk channel status on pipe %s: %w", pipe.Pipe, err)
	}
	var res bulkChannelStatusResponse
	if err := jsonrs.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("decoding bulk channel status response: %w", err)
	}
	return res.ChannelStatuses, nil
}

func pipePath(pipe PipeRef) string {
	return "/databases/" + url.PathEscape(pipe.Database) +
		"/schemas/" + url.PathEscape(pipe.Schema) +
		"/pipes/" + url.PathEscape(pipe.Pipe)
}

func channelPath(ref ChannelRef) string {
	return pipePath(ref.PipeRef) + "/channels/" + url.PathEscape(ref.Channel)
}

// The URL's query holds the continuation token.
func withoutURL(err error) error {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		return fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err)
	}
	return err
}

type request struct {
	method          string
	path            string     // below the ingest host
	query           url.Values // a request id is always added
	body            []byte
	contentType     string
	contentEncoding string
	rawBytes        int // uncompressed size of the body; 0 sends none
}

func (c *Client) call(ctx context.Context, r request) ([]byte, error) {
	host, err := c.host(ctx)
	if err != nil {
		return nil, err
	}
	query := r.query
	if query == nil {
		query = url.Values{}
	}
	requestID := uuid.NewString()
	query.Set("requestId", requestID)

	ctx = context.WithValue(ctx, refreshedToken{}, new(atomic.Bool))
	req, err := retryablehttp.NewRequestWithContext(ctx, r.method, "https://"+host+r.path+"?"+query.Encode(), r.body)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set(headerSnowflakeAuthorizationToken, "OAUTH")
	req.Header.Set("Accept", contentTypeJSON) // observed: without it, Snowflake answers 400
	req.Header.Set("Content-Type", r.contentType)
	if r.contentEncoding != "" {
		req.Header.Set("Content-Encoding", r.contentEncoding)
	}
	if r.rawBytes > 0 {
		req.Header.Set(headerUncompressedContentLength, strconv.Itoa(r.rawBytes))
	}
	req.Header.Set("User-Agent", userAgent)
	if err := c.authorize(req.Request); err != nil {
		return nil, err
	}

	resp, err := c.ingest.Do(req)
	if err != nil {
		return nil, fmt.Errorf("sending request: %w", withoutURL(err))
	}
	defer func() { httputil.CloseResponse(resp) }()

	resBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		apiErr := newAPIError(resp.StatusCode, resBody)
		apiErr.RequestID = requestID
		return nil, apiErr
	}
	return resBody, nil
}

func (c *Client) authorize(req *http.Request) error {
	token, err := c.tokens.Token(req.Context(), req.URL.Host)
	if err != nil {
		return fmt.Errorf("getting token: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

type refreshedToken struct{}

// Snowflake asks to renew the token and retry a 401 or 403; a second one means a config or grant problem.
func (c *Client) checkRetry(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if err == nil && ctx.Err() == nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		if refreshed, ok := ctx.Value(refreshedToken{}).(*atomic.Bool); ok && refreshed.CompareAndSwap(false, true) {
			c.tokens.Invalidate()
			return true, nil
		}
	}
	return retryPolicy(ctx, resp, err)
}

// Snowflake's retry policy: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func retryPolicy(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if err != nil {
		return retryablehttp.DefaultRetryPolicy(ctx, resp, err) // connection errors
	}
	if resp.StatusCode == http.StatusOK {
		return false, nil
	}
	return retryableResponse(resp), nil
}

func retryableResponse(resp *http.Response) bool {
	body, err := io.ReadAll(resp.Body)
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return err != nil || newAPIError(resp.StatusCode, body).retryable()
}

func (c *Client) host(ctx context.Context) (string, error) {
	c.hostMu.Lock()
	defer c.hostMu.Unlock()
	if c.ingestHost != "" {
		return c.ingestHost, nil
	}

	signed, err := c.tokens.keyPairJWT()
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.accountURL+"/v2/streaming/hostname", http.NoBody)
	if err != nil {
		return "", fmt.Errorf("creating hostname request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set(headerSnowflakeAuthorizationToken, "KEYPAIR_JWT")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", contentTypeJSON)

	resp, err := c.bootstrap.Do(req)
	if err != nil {
		return "", fmt.Errorf("sending hostname request: %w", withoutURL(err))
	}
	defer func() { httputil.CloseResponse(resp) }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("reading hostname response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("discovering ingest host: %w", newAPIError(resp.StatusCode, body))
	}
	host := strings.TrimSpace(string(body))
	var parsed struct {
		Hostname string `json:"hostname"`
	}
	if jsonrs.Unmarshal(body, &parsed) == nil && parsed.Hostname != "" {
		host = parsed.Hostname
	}
	if host == "" {
		return "", errors.New("discovering ingest host: empty hostname")
	}
	// Underscores aren't valid in host names; Snowflake's example replaces them with dashes: https://github.com/snowflakedb/snowpipe-streaming-sdk-examples/blob/356f25406d395737e6a6cb816919ae4467689253/python-rest-example/elastic_channel_quickstart.py#L217
	c.ingestHost = strings.ReplaceAll(host, "_", "-")
	return c.ingestHost, nil
}
