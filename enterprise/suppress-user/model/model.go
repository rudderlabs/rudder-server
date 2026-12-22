package model

import (
	"encoding/base64"
	"errors"
	"time"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

var (
	ErrRestoring    = errors.New("repository is restoring")
	ErrNotSupported = errors.New("operation not supported")
	SyncDoneMarker  = ".sync_done"
	ErrKeyNotFound  = errors.New("key not found")
)
var Wildcard = "*"

type Suppression struct {
	WorkspaceID string    `json:"workspaceId"`
	Canceled    bool      `json:"canceled"`
	UserID      string    `json:"userId"`
	CreatedAt   time.Time `json:"createdAt"`
	SourceIDs   []string  `json:"sourceIds"`
}

type Metadata struct {
	CreatedAt time.Time
}

// SyncToken is the regulations API sync token that starts a sync at SyncStartTime.
type SyncToken struct {
	SyncStartTime time.Time
	SyncSeqId     int
}

// LatestSyncHours is how many hours back the latest suppressions go by default: those of the backup service's
// latest export, and those the gateway syncs from the API when it cannot restore that export.
const LatestSyncHours = 30 * 24

// NewSyncToken returns an encoded token for syncing the suppressions since start.
func NewSyncToken(start time.Time) ([]byte, error) {
	token, err := jsonrs.Marshal(SyncToken{SyncStartTime: start, SyncSeqId: -1})
	if err != nil {
		return nil, err
	}
	return []byte(base64.StdEncoding.EncodeToString(token)), nil
}
