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
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/go-retryablehttp"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/httputil"
)

const (
	DefaultMaxRetries     = 5 // our choice, far under the documented 1-hour cap: the next batch retries failed jobs
	DefaultMinRetryWait   = 100 * time.Millisecond
	DefaultMaxRetryWait   = 10 * time.Second
	defaultRequestTimeout = time.Minute
)

type Config struct {
	Account    string
	User       string
	Role       string
	PrivateKey *rsa.PrivateKey
}

type Client struct {
	ingest     *retryablehttp.Client // ingest host, scoped token: a 401 or 403 renews it and retries once
	account    *http.Client          // account host (hostname, token exchange), key-pair JWT: a 401 or 403 isn't retried
	accountURL string

	tokens *tokenSource

	hostMu     sync.Mutex
	ingestHost string
}

type Opt func(*options)

type options struct {
	httpClient *http.Client
	accountURL string
	maxRetries int
	minWait    time.Duration
	maxWait    time.Duration
}

type request struct {
	method          string
	path            string
	query           url.Values
	body            []byte
	contentType     string
	contentEncoding string
	rawBytes        int // uncompressed size of the body; 0 sends no length header
}

func New(conf Config, opts ...Opt) (*Client, error) {
	if conf.Account == "" || conf.User == "" || conf.PrivateKey == nil {
		return nil, fmt.Errorf("creating snowpipe streaming client: %w", errMissingCredentials)
	}
	o := options{
		accountURL: "https://" + conf.Account + ".snowflakecomputing.com",
		maxRetries: DefaultMaxRetries,
		minWait:    DefaultMinRetryWait,
		maxWait:    DefaultMaxRetryWait,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if o.httpClient == nil {
		o.httpClient = &http.Client{Timeout: defaultRequestTimeout}
	}
	c := &Client{accountURL: o.accountURL}
	c.ingest = o.retrying(retryPolicy, c.authorize)
	c.account = o.retrying(retryPolicy, nil).StandardClient()
	tokens, err := newTokenSource(conf, c.accountURL, c.account)
	if err != nil {
		return nil, fmt.Errorf("creating snowpipe streaming client: %w", err)
	}
	c.tokens = tokens
	return c, nil
}

func WithHTTPClient(httpClient *http.Client) Opt {
	return func(o *options) {
		o.httpClient = httpClient
	}
}

func WithRetries(maxRetries int, minWait, maxWait time.Duration) Opt {
	return func(o *options) {
		o.maxRetries = maxRetries
		o.minWait = minWait
		o.maxWait = maxWait
	}
}

func (o options) retrying(check retryablehttp.CheckRetry, prepare retryablehttp.PrepareRetry) *retryablehttp.Client {
	return &retryablehttp.Client{
		HTTPClient:   o.httpClient,
		RetryWaitMin: o.minWait,
		RetryWaitMax: o.maxWait,
		RetryMax:     o.maxRetries,
		CheckRetry:   check,
		Backoff:      jitteredBackoff,
		PrepareRetry: prepare,
		ErrorHandler: retryablehttp.PassthroughErrorHandler,
	}
}

// Snowflake asks for exponential backoff with jitter: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func jitteredBackoff(minWait, maxWait time.Duration, attempt int, resp *http.Response) time.Duration {
	wait := retryablehttp.DefaultBackoff(minWait, maxWait, attempt, resp)
	return wait + rand.N(wait/2+1) //nolint:gosec // jitter, not security
}

// Snowflake's retry policy: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func retryPolicy(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if err != nil {
		return retryablehttp.DefaultRetryPolicy(ctx, resp, err)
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

// Reopening discards uncommitted rows; no offset token is sent, as it would overwrite the committed offset.
func (c *Client) OpenChannel(ctx context.Context, ref ChannelRef) (*OpenChannelResponse, error) {
	var res OpenChannelResponse
	err := c.call(ctx, request{
		method:      http.MethodPut,
		path:        "/v2/streaming" + channelPath(ref),
		body:        []byte("{}"),
		contentType: contentTypeJSON,
	}, &res)
	if err != nil {
		return nil, fmt.Errorf("opening channel %s on pipe %s: %w", ref.Channel, ref.Pipe, err)
	}
	if res.NextContinuationToken == "" {
		return nil, fmt.Errorf("decoding open channel response: %w", errMissingContinuationToken)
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
	query.Set("startOffsetToken", req.StartOffsetToken)
	query.Set("endOffsetToken", req.EndOffsetToken)
	var res AppendRowsResponse
	err := c.call(ctx, request{
		method:          http.MethodPost,
		path:            path,
		query:           query,
		body:            req.Body,
		contentType:     contentTypeNDJSON,
		contentEncoding: "zstd",
		rawBytes:        req.RawBytes,
	}, &res)
	if err != nil {
		return nil, fmt.Errorf("appending rows to channel %s on pipe %s: %w", ref.Channel, ref.Pipe, err)
	}
	if res.NextContinuationToken == "" {
		return nil, fmt.Errorf("decoding append rows response: %w", errMissingContinuationToken)
	}
	return &res, nil
}

func (c *Client) BulkChannelStatus(ctx context.Context, pipe PipeRef, channelNames []string) (map[string]ChannelStatus, error) {
	path := "/v2/streaming" + pipePath(pipe) + ":bulk-channel-status"
	reqBody, err := jsonrs.Marshal(bulkChannelStatusRequest{ChannelNames: channelNames})
	if err != nil {
		return nil, fmt.Errorf("marshalling bulk channel status request: %w", err)
	}
	var res bulkChannelStatusResponse
	if err := c.call(ctx, request{method: http.MethodPost, path: path, body: reqBody, contentType: contentTypeJSON}, &res); err != nil {
		return nil, fmt.Errorf("getting bulk channel status on pipe %s: %w", pipe.Pipe, err)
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

func (c *Client) call(ctx context.Context, r request, out any) error {
	host, err := c.host(ctx)
	if err != nil {
		return err
	}
	query := r.query
	if query == nil {
		query = url.Values{}
	}
	requestID := uuid.NewString()
	query.Set("requestId", requestID)

	req, err := retryablehttp.NewRequestWithContext(ctx, r.method, "https://"+host+r.path+"?"+query.Encode(), r.body)
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set(headerSnowflakeAuthorizationToken, "OAUTH")
	req.Header.Set("Accept", contentTypeJSON) // Snowflake answers 400 without it
	req.Header.Set("Content-Type", r.contentType)
	if r.contentEncoding != "" {
		req.Header.Set("Content-Encoding", r.contentEncoding)
	}
	if r.rawBytes > 0 {
		req.Header.Set(headerUncompressedContentLength, strconv.Itoa(r.rawBytes))
	}
	req.Header.Set("User-Agent", userAgent)
	if err := c.authorize(req.Request); err != nil {
		return err
	}
	resp, err := c.ingest.Do(req)
	if err == nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		// Snowflake asks to renew the token and retry once; a second refusal means a config or grant problem.
		httputil.CloseResponse(resp)
		c.tokens.Invalidate()
		if err := c.authorize(req.Request); err != nil {
			return err
		}
		resp, err = c.ingest.Do(req)
	}
	if err != nil {
		c.forgetHost() // a transport error may mean the ingest host moved: discover it again on the next call
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			err = fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err) // the URL's query holds the continuation token
		}
		return fmt.Errorf("sending request: %w", err)
	}
	defer func() { httputil.CloseResponse(resp) }()

	if resp.StatusCode != http.StatusOK {
		resBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("reading response: %w", err)
		}
		apiErr := newAPIError(resp.StatusCode, resBody)
		apiErr.RequestID = requestID
		if apiErr.StatusCode == http.StatusNotFound && apiErr.Code == "" {
			c.forgetHost() // not Snowflake's answer: the host may have moved
		}
		return apiErr
	}
	if err := jsonrs.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decoding response: %w", err)
	}
	return nil
}

func (c *Client) authorize(req *http.Request) error {
	token, err := c.tokens.Token(req.Context(), req.URL.Host)
	if err != nil {
		return fmt.Errorf("getting token: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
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

	resp, err := c.account.Do(req)
	if err != nil {
		return "", fmt.Errorf("sending hostname request: %w", err)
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
	if host == "" {
		return "", fmt.Errorf("discovering ingest host: %w", errEmptyHostname)
	}
	// Underscores aren't valid in host names; Snowflake asks for dashes: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-tutorial
	c.ingestHost = strings.ReplaceAll(host, "_", "-")
	return c.ingestHost, nil
}

// Snowflake doesn't document how long the host can be cached.
func (c *Client) forgetHost() {
	c.hostMu.Lock()
	defer c.hostMu.Unlock()
	c.ingestHost = ""
}
