package suppression

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/services/controlplane/identity"
)

func TestSyncer(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		require.Panics(t, func() {
			MustNewSyncer(
				"", &identity.NOOP{}, nil,
				WithHttpClient(&http.Client{}),
				WithPageSize(1),
				WithLogger(logger.NOP))
		})
	})
	t.Run("options", func(t *testing.T) {
		httpClient := &http.Client{}
		pageSize := 1
		log := logger.NOP
		s := MustNewSyncer(
			"", &identity.Workspace{}, nil,
			WithHttpClient(httpClient),
			WithPageSize(pageSize),
			WithLogger(log))

		require.Equal(t, httpClient, s.client)
		require.Equal(t, pageSize, s.pageSize)
		require.Equal(t, log, s.log)
	})
	t.Run("sync loop retries a failed first sync every initial retry interval", func(t *testing.T) {
		const pollInterval = time.Second
		var mu sync.Mutex
		var times []time.Time
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			times = append(times, time.Now())
			first := len(times) == 1
			mu.Unlock()
			if first {
				_, _ = w.Write([]byte("{")) // fails the sync without the request being retried
				return
			}
			body, _ := jsonrs.Marshal(suppressionsResponse{Token: "token"})
			_, _ = w.Write(body)
		}))
		t.Cleanup(srv.Close)

		s := MustNewSyncer(srv.URL, &identity.Workspace{WorkspaceID: "workspace-1"}, NewMemoryRepository(logger.NOP),
			WithPollIntervalFn(func() time.Duration { return pollInterval }),
			WithInitialRetryInterval(10*time.Millisecond),
		)

		ctx, cancel := context.WithCancel(t.Context())
		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			s.SyncLoop(ctx, nil)
		}()
		t.Cleanup(func() {
			cancel()
			<-loopDone
		})

		requests := func() []time.Time {
			mu.Lock()
			defer mu.Unlock()
			return append([]time.Time(nil), times...)
		}
		require.Eventually(t, func() bool { return len(requests()) >= 3 }, 10*time.Second, 10*time.Millisecond)
		got := requests()
		require.Less(t, got[1].Sub(got[0]), pollInterval, "failed first sync should be retried before the poll interval")
		require.GreaterOrEqual(t, got[2].Sub(got[1]), pollInterval, "syncs after a success should wait for the poll interval")
	})
}
