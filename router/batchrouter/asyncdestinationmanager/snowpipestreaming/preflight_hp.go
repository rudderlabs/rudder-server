package snowpipestreaming

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Pre-flight opens an HP channel on one of the destination's tables, sending no rows, before it is switched to HP. A
// failure's [PreflightError] says whether auth, network, grants or the table's default pipe failed.

// PreflightCheck is what a failed pre-flight found not working.
type PreflightCheck string

const (
	// PreflightAuth: the key, user or role was refused, including a 401 that persisted after a token refresh.
	PreflightAuth PreflightCheck = "auth"
	// PreflightNetwork: Snowflake was unreachable, or still failing or throttling after retries.
	PreflightNetwork PreflightCheck = "network"
	// PreflightGrants: the role authenticated, but was refused on the channel (403).
	PreflightGrants PreflightCheck = "grants"
	// PreflightTable: the table, its schema or its default pipe doesn't exist, or the role can't see it.
	PreflightTable PreflightCheck = "table"
	// PreflightOther: anything else, e.g. an unhealthy channel or an undecodable config.
	PreflightOther PreflightCheck = "other"
)

// PreflightError is a failed pre-flight. It carries identifiers only, never a response body or a credential.
type PreflightError struct {
	Check PreflightCheck
	Err   error
}

func (e *PreflightError) Error() string {
	return fmt.Sprintf("snowpipe streaming pre-flight failed on %s: %v", e.Check, e.Err)
}

func (e *PreflightError) Unwrap() error { return e.Err }

// preflightChannelSuffix keeps the pre-flight off production channels: opening one discards its uncommitted rows and
// invalidates its tokens. Nothing is appended to it, so no import depends on its offsets.
const preflightChannelSuffix = "-preflight"

// A manager of its own has its own channel state, so the serving managers' is untouched.
func Preflight(ctx context.Context, conf *config.Config, log logger.Logger, destination *backendconfig.DestinationT, table string) error {
	base := New(conf, log, stats.NOP, destination)
	m := NewV2(conf, stats.NOP, destination, base)
	return m.Preflight(ctx, table)
}

// Opens a channel on the table (the discards table if empty) with a client of its own and sends no rows; the table is
// never created and m's channels are untouched, so it is safe next to uploads.
func (m *ManagerV2) Preflight(ctx context.Context, table string) error {
	var destConf destConfig
	if err := destConf.Decode(m.destination.Config); err != nil {
		return &PreflightError{Check: PreflightOther, Err: fmt.Errorf("decoding destination config: %w", err)}
	}
	if table == "" {
		table = discardsTable()
	} else {
		table = whutils.ToProviderCase(whutils.SnowpipeStreaming, table)
	}
	api, err := m.newAPI(credentialsOf(&destConf))
	if err != nil {
		return &PreflightError{Check: PreflightAuth, Err: fmt.Errorf("creating snowflake client: %w", err)}
	}
	// Authenticate first, so that a refused key or role isn't mistaken for a refused table.
	if err := api.Authenticate(ctx); err != nil {
		return classifyPreflight(err, true)
	}
	ref := restapi.ChannelRef{
		PipeRef: restapi.DefaultPipe(destConf.Database, destConf.Namespace, table),
		Channel: m.destination.ID + preflightChannelSuffix,
	}
	res, err := api.OpenChannel(ctx, ref)
	if err != nil {
		return classifyPreflight(err, false)
	}
	if !res.ChannelStatus.Healthy() {
		return &PreflightError{Check: PreflightOther, Err: fmt.Errorf("channel %s on pipe %s opened with status %s", ref.Channel, ref.Pipe, res.ChannelStatus.ChannelStatusCode)}
	}
	m.logger.Infon("Pre-flight check passed",
		logger.NewStringField("pipe", ref.Pipe),
		logger.NewStringField("channel", ref.Channel),
	)
	return nil
}

// classifyPreflight: authenticating is set for host discovery and token exchange, where any refusal is about the key,
// user or role.
func classifyPreflight(err error, authenticating bool) *PreflightError {
	apiErr, _ := errors.AsType[*restapi.APIError](err)
	status := 0
	if apiErr != nil {
		status = apiErr.StatusCode
	}
	check := PreflightOther
	switch {
	case isNetworkError(err), restapi.IsRetryable(err):
		check = PreflightNetwork
	case authenticating, status == http.StatusUnauthorized: // a 401 persisted after a token refresh
		check = PreflightAuth
	case isTableGone(err):
		check = PreflightTable
	case status == http.StatusForbidden: // the role authenticated, but was refused on the table
		check = PreflightGrants
	}
	return &PreflightError{Check: check, Err: err}
}

// isNetworkError reports whether a call failed before Snowflake answered.
func isNetworkError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	return false
}
