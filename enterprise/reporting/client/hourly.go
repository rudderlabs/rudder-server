package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

const RouteHourlyCompleteness Route = "/v2/contract-usage/emitter-windows"

type HourlyClient struct {
	client *http.Client
	url    string
	token  string
}

func NewHourlyClient(baseURL, token string, timeout time.Duration) (*HourlyClient, error) {
	endpoint, err := RouteHourlyCompleteness.URL(baseURL)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" {
		return nil, errors.New("invalid hourly reporting URL")
	}
	if endpoint.Scheme != "https" && !isLocalHTTP(endpoint) {
		return nil, errors.New("hourly reporting requires HTTPS")
	}
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("invalid hourly reporting bearer credential")
	}
	return &HourlyClient{
		url:   endpoint.String(),
		token: token,
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func isLocalHTTP(endpoint url.URL) bool {
	switch endpoint.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return endpoint.Scheme == "http"
	default:
		return false
	}
}

// Send returns a durable receiver acknowledgment. Only the expected receiver
// reason acknowledges an outbox entry. In particular, a seal can return a
// reconciliation reason until both sides agree on the minute points.
func (c *HourlyClient) Send(ctx context.Context, payload []byte, expectedReason string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return "", errors.New("creating hourly reporting request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.client.Do(req)
	if err != nil {
		return "", errors.New("sending hourly reporting request")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("hourly reporting HTTP status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 {
		return "", errors.New("reading hourly reporting response")
	}
	// Decode the nullable reason separately to distinguish null from an absent
	// field. An unexpected or partial success response must be replayed.
	var fields map[string]any
	if err := jsonrs.Unmarshal(body, &fields); err != nil {
		return "", errors.New("decoding hourly reporting acknowledgment")
	}
	revision, validRevision := fields["revision"].(string)
	reasonField, hasReason := fields["reason"]
	reason, isStringReason := reasonField.(string)
	if !validRevision || revision == "" || len(revision) > 256 || !hasReason {
		return "", errors.New("invalid hourly reporting acknowledgment")
	}
	if (expectedReason == "" && reasonField == nil) || (isStringReason && reason == expectedReason && expectedReason != "") {
		return revision, nil
	}
	switch reason {
	case "aggregate_pending", "backfill_pending", "backfill_conflict", "reconciliation_mismatch", "metrics_changed",
		"raw_retention", "unmapped_meter":
		return "", fmt.Errorf("hourly reporting receiver reason %s", reason)
	default:
		return "", errors.New("unexpected hourly reporting acknowledgment reason")
	}
}
