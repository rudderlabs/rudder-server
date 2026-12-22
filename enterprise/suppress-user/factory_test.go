package suppression

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	"github.com/rudderlabs/rudder-server/admin"
	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/enterprise/suppress-user/internal/badgerdb"
	"github.com/rudderlabs/rudder-server/enterprise/suppress-user/model"
	mocksBackendConfig "github.com/rudderlabs/rudder-server/mocks/backend-config"
	"github.com/rudderlabs/rudder-server/services/controlplane/identity"
	"github.com/rudderlabs/rudder-server/services/diagnostics"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/types"
)

func TestSuppressionSetup(t *testing.T) {
	tmpDir, err := backupDir(t.TempDir())
	require.NoError(t, err)
	srv := httptest.NewServer(httpHandler(t, tmpDir))
	defer t.Cleanup(srv.Close)
	t.Setenv("WORKSPACE_TOKEN", "216Co97d9So9TkqphM0cxBzRxc3")
	t.Setenv("CONFIG_BACKEND_URL", srv.URL)
	t.Setenv("SUPPRESS_USER_BACKUP_SERVICE_URL", srv.URL)
	t.Setenv("SUPPRESS_BACKUP_URL", srv.URL)
	t.Setenv("SUPPRESS_USER_BACKEND_URL", srv.URL)
	dir, err := os.MkdirTemp("/tmp", "rudder-server")
	require.NoError(t, err)
	t.Setenv("RUDDER_TMPDIR", dir)
	defer os.RemoveAll(dir)
	config.Set("Diagnostics.enableDiagnostics", false)
	admin.Init()
	misc.Init()
	diagnostics.Init()
	backendconfig.Init()

	require.NoError(t, backendconfig.Setup(nil))
	defer backendconfig.DefaultBackendConfig.Stop()
	backendconfig.DefaultBackendConfig.StartWithIDs(context.TODO(), "")

	generateTestData(t, tmpDir)

	t.Run(
		"should setup badgerdb and syncer successfully after getting suppression from backup service",
		func(t *testing.T) {
			f := Factory{
				EnterpriseToken: "token",
				Log:             logger.NOP,
			}
			ctx, cancel := context.WithCancel(context.Background())
			h, err := f.Setup(ctx, backendconfig.DefaultBackendConfig)
			require.NoError(t, err, "Error in setting up suppression feature")
			v := h.GetSuppressedUser("workspace-1", "user-1", "src-1")
			require.NotNil(t, v)
			require.Eventually(t, func() bool {
				return h.GetSuppressedUser("workspace-2", "user-2", "src-4") != nil
			}, time.Second*15, time.Millisecond*100, "User should be suppressed")
			cancel()
			time.Sleep(time.Second * 2)
			h2, err := f.Setup(context.Background(), backendconfig.DefaultBackendConfig)
			require.NoError(t, err, "Error in setting up suppression feature")
			require.NotNil(t, h2.GetSuppressedUser("workspace-2", "user-2", "src-4"))
		},
	)
	t.Run(
		"should setup in-memory suppression db",
		func(t *testing.T) {
			f := Factory{
				EnterpriseToken: "token",
				Log:             logger.NOP,
			}
			t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_USE_BADGER_DB", "false")
			h, err := f.Setup(context.Background(), backendconfig.DefaultBackendConfig)
			require.NoError(t, err, "Error in setting up suppression feature")
			require.Nil(t, h.GetSuppressedUser("workspace-1", "user-1", "src-1"))
		},
	)
}

func TestSuppressionSetupWithoutBackupService(t *testing.T) {
	setup := func(t *testing.T, maxSeedWait string, suppressions http.HandlerFunc) types.UserSuppression {
		t.Helper()
		srv := httptest.NewServer(suppressions)
		t.Cleanup(srv.Close)
		t.Setenv("SUPPRESS_USER_BACKEND_URL", srv.URL)
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_MAX_SEED_WAIT", maxSeedWait)
		dir, err := os.MkdirTemp("/tmp", "rudder-server")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		t.Setenv("RUDDER_TMPDIR", dir)

		bc := mocksBackendConfig.NewMockBackendConfig(gomock.NewController(t))
		bc.EXPECT().WaitForConfig(gomock.Any()).Return()
		bc.EXPECT().Identity().Return(&identity.Workspace{WorkspaceID: "workspace-1"})

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		f := Factory{EnterpriseToken: "token", Log: logger.NOP}
		h, err := f.Setup(ctx, bc)
		require.NoError(t, err)
		return h
	}
	suppressed := func(w http.ResponseWriter, _ *http.Request) {
		body, _ := jsonrs.Marshal(suppressionsResponse{
			Items: []model.Suppression{{WorkspaceID: "workspace-1", UserID: "user-1", SourceIDs: []string{"src-1"}}},
			Token: "token",
		})
		_, _ = w.Write(body)
	}

	for _, useBadgerDB := range []string{"true", "false"} {
		t.Run("useBadgerDB="+useBadgerDB, func(t *testing.T) {
			t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_USE_BADGER_DB", useBadgerDB)

			t.Run("returns once the first sync is done", func(t *testing.T) {
				start := time.Now()
				h := setup(t, "1m", suppressed)
				require.Less(t, time.Since(start), time.Minute)
				require.NotNil(t, h.GetSuppressedUser("workspace-1", "user-1", "src-1"))
			})

			t.Run("returns after maxSeedWait if the first sync is slow", func(t *testing.T) {
				release := make(chan struct{})
				releaseOnce := sync.OnceFunc(func() { close(release) })
				start := time.Now()
				h := setup(t, "200ms", func(w http.ResponseWriter, r *http.Request) {
					// The timeout keeps a failing test from blocking Setup and srv.Close forever.
					select {
					case <-release:
					case <-time.After(10 * time.Second):
					}
					suppressed(w, r)
				})
				t.Cleanup(releaseOnce) // runs before srv.Close, which waits for the handler
				elapsed := time.Since(start)
				require.GreaterOrEqual(t, elapsed, 200*time.Millisecond)
				require.Less(t, elapsed, 5*time.Second)
				require.Nil(t, h.GetSuppressedUser("workspace-1", "user-1", "src-1"))

				releaseOnce()
				require.Eventually(t, func() bool {
					return h.GetSuppressedUser("workspace-1", "user-1", "src-1") != nil
				}, 5*time.Second, 10*time.Millisecond)
			})

			t.Run("waits up to maxSeedWait if the first sync fails", func(t *testing.T) {
				start := time.Now()
				setup(t, "200ms", func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte("{")) // fails the sync without the request being retried
				})
				require.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond)
			})
		})
	}
}

func TestSuppressionSetupBackupServiceUnavailable(t *testing.T) {
	t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_MAX_SEED_WAIT", "1m")
	type backupService struct {
		// latestExportStatus and fullExportStatus return the status code of each export request;
		// on 200 the export is served, on cutExport half of it is sent before the connection is dropped,
		// on stallExport half of it is sent before the response stalls until the client gives up,
		// on noResponse nothing is sent until the client gives up, on emptyExport an empty body is served.
		latestExportStatus func() int
		fullExportStatus   func() int
	}
	const (
		cutExport   = -1
		stallExport = -2
		emptyExport = -3
		noResponse  = -4
	)
	// The latest export suppresses user-1, the full export also user-2, the API suppresses user-api.
	// setup returns the handler and the tokens of the API requests.
	setup := func(t *testing.T, backup backupService) (types.UserSuppression, func() []string) {
		t.Helper()
		backupDir, err := backupDir(t.TempDir())
		require.NoError(t, err)
		generateTestData(t, backupDir)

		export := func(name string, status func() int) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				switch s := status(); s {
				case http.StatusOK:
					http.ServeFile(w, r, path.Join(backupDir, name))
				case cutExport, stallExport:
					data, err := os.ReadFile(path.Join(backupDir, name))
					require.NoError(t, err)
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					_, _ = w.Write(data[:len(data)/2])
					w.(http.Flusher).Flush()
					if s == stallExport {
						// The timeout keeps a failing test from blocking srv.Close forever.
						select {
						case <-r.Context().Done():
						case <-time.After(10 * time.Second):
						}
					}
					panic(http.ErrAbortHandler)
				case noResponse:
					// The timeout keeps a failing test from blocking srv.Close forever.
					select {
					case <-r.Context().Done():
					case <-time.After(10 * time.Second):
					}
					panic(http.ErrAbortHandler)
				case emptyExport:
				default:
					w.WriteHeader(s)
				}
			}
		}
		var tokensMu sync.Mutex
		var tokens []string
		mux := chi.NewMux()
		mux.Get("/latest-export", export("latest-export", backup.latestExportStatus))
		mux.Get("/full-export", export("full-export", backup.fullExportStatus))
		mux.Get("/dataplane/workspaces/{workspace_id}/regulations/suppressions", func(w http.ResponseWriter, r *http.Request) {
			tokensMu.Lock()
			tokens = append(tokens, r.URL.Query().Get("pageToken"))
			tokensMu.Unlock()
			body, _ := jsonrs.Marshal(suppressionsResponse{
				Items: []model.Suppression{{WorkspaceID: "workspace-1", UserID: "user-api", SourceIDs: []string{"src-1"}}},
				Token: "token",
			})
			_, _ = w.Write(body)
		})
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		t.Setenv("SUPPRESS_USER_BACKEND_URL", srv.URL)
		t.Setenv("SUPPRESS_USER_BACKUP_SERVICE_URL", srv.URL)
		dir, err := os.MkdirTemp("/tmp", "rudder-server")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		t.Setenv("RUDDER_TMPDIR", dir)

		bc := mocksBackendConfig.NewMockBackendConfig(gomock.NewController(t))
		bc.EXPECT().WaitForConfig(gomock.Any()).Return()
		bc.EXPECT().Identity().Return(&identity.Workspace{WorkspaceID: "workspace-1"})

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		f := Factory{EnterpriseToken: "token", Log: logger.NOP}
		h, err := f.Setup(ctx, bc)
		require.NoError(t, err)
		return h, func() []string {
			tokensMu.Lock()
			defer tokensMu.Unlock()
			return slices.Clone(tokens)
		}
	}
	// requireLatestFromAPI checks that the latest suppressions were synced from the API, starting 30 days ago.
	requireLatestFromAPI := func(t *testing.T, h types.UserSuppression, tokens []string) {
		t.Helper()
		require.NotNil(t, h.GetSuppressedUser("workspace-1", "user-api", "src-1"))
		require.Nil(t, h.GetSuppressedUser("workspace-1", "user-1", "src-1"))

		require.NotEmpty(t, tokens)
		decoded, err := base64.StdEncoding.DecodeString(tokens[0])
		require.NoError(t, err)
		var token model.SyncToken
		require.NoError(t, jsonrs.Unmarshal(decoded, &token))
		require.Equal(t, -1, token.SyncSeqId)
		require.WithinDuration(t, time.Now().Add(-model.LatestSyncHours*time.Hour), token.SyncStartTime, time.Minute)

		fullPath, _, err := getRepoPath()
		require.NoError(t, err)
		require.False(t, alreadySynced(fullPath))
	}

	t.Run("syncs the latest suppressions from the API right away when the backup service has no export", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "1m")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		var requests atomic.Int64
		notFound := func() int { return http.StatusNotFound }
		start := time.Now()
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int {
				requests.Add(1)
				return http.StatusNotFound
			},
			fullExportStatus: notFound,
		})
		require.Less(t, time.Since(start), 30*time.Second)
		require.EqualValues(t, 1, requests.Load())
		requireLatestFromAPI(t, h, tokens())
	})

	t.Run("uses the latest export once the backup service recovers", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "1m")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		var requests atomic.Int64
		h, _ := setup(t, backupService{
			latestExportStatus: func() int {
				switch requests.Add(1) {
				case 1:
					return http.StatusServiceUnavailable
				case 2:
					return cutExport
				default:
					return http.StatusOK
				}
			},
			fullExportStatus: func() int { return http.StatusOK },
		})
		require.EqualValues(t, 3, requests.Load())
		require.NotNil(t, h.GetSuppressedUser("workspace-1", "user-1", "src-1"))

		fullPath, _, err := getRepoPath()
		require.NoError(t, err)
		require.Eventually(t, func() bool { return alreadySynced(fullPath) }, 10*time.Second, 10*time.Millisecond)
	})

	t.Run("syncs the latest suppressions from the API when the backup service keeps failing, then switches to the full export", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "200ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		statsStore, err := memstats.New()
		require.NoError(t, err)
		defaultStats := stats.Default
		stats.Default = statsStore
		t.Cleanup(func() { stats.Default = defaultStats })
		latestRepoActive := func() float64 {
			return statsStore.Get("suppress_user_latest_repository_active", stats.Tags{}).LastValue()
		}
		fullExportAvailable := make(chan struct{})
		makeFullExportAvailable := sync.OnceFunc(func() { close(fullExportAvailable) })
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int { return http.StatusServiceUnavailable },
			fullExportStatus: func() int {
				// The timeout keeps a failing test from blocking srv.Close forever.
				select {
				case <-fullExportAvailable:
				case <-time.After(10 * time.Second):
				}
				return http.StatusOK
			},
		})
		t.Cleanup(makeFullExportAvailable) // runs before srv.Close, which waits for the handler
		requireLatestFromAPI(t, h, tokens())
		require.EqualValues(t, 1, latestRepoActive())

		makeFullExportAvailable()
		fullPath, _, err := getRepoPath()
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return alreadySynced(fullPath) && h.GetSuppressedUser("workspace-2", "user-2", "src-4") != nil
		}, 10*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool { return latestRepoActive() == 0 }, 10*time.Second, 10*time.Millisecond)
	})

	t.Run("retries the full export when it is missing, the backup service does not respond, its download fails, stalls or it is empty, without syncing all suppressions from the API", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_TIMEOUT", "1s")
		var requests atomic.Int64
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int { return http.StatusOK },
			fullExportStatus: func() int {
				switch requests.Add(1) {
				case 1:
					return http.StatusNotFound
				case 2:
					return noResponse
				case 3:
					return cutExport
				case 4:
					return stallExport
				case 5:
					return emptyExport
				default:
					return http.StatusOK
				}
			},
		})
		fullPath, _, err := getRepoPath()
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return alreadySynced(fullPath) && h.GetSuppressedUser("workspace-2", "user-2", "src-4") != nil
		}, 8*time.Second, 10*time.Millisecond)
		require.EqualValues(t, 6, requests.Load())
		require.NotContains(t, tokens(), "")
	})
	t.Run("syncs the latest suppressions from the API when the latest export download fails", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "200ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int { return cutExport },
			fullExportStatus:   func() int { return http.StatusNotFound },
		})
		requireLatestFromAPI(t, h, tokens())
	})
	t.Run("syncs the latest suppressions from the API when the latest export download stalls", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "500ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_MAX_SEED_WAIT", "100ms")
		start := time.Now()
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int { return stallExport },
			fullExportStatus:   func() int { return http.StatusNotFound },
		})
		elapsed := time.Since(start)
		require.GreaterOrEqual(t, elapsed, 500*time.Millisecond)
		require.Less(t, elapsed, 5*time.Second)

		lookupDone := make(chan struct{})
		go func() {
			defer close(lookupDone)
			h.GetSuppressedUser("workspace-1", "user-1", "src-1")
		}()
		select {
		case <-lookupDone:
		case <-time.After(5 * time.Second):
			t.Fatal("suppression lookup does not return")
		}
		require.Eventually(t, func() bool {
			return h.GetSuppressedUser("workspace-1", "user-api", "src-1") != nil
		}, 5*time.Second, 10*time.Millisecond)
		requireLatestFromAPI(t, h, tokens())
	})
	t.Run("syncs the latest suppressions from the API when the backup service does not respond", func(t *testing.T) {
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_MAX_WAIT", "200ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_RETRY_INTERVAL", "10ms")
		t.Setenv("RSERVER_BACKEND_CONFIG_REGULATIONS_BACKUP_SERVICE_TIMEOUT", "100ms")
		release := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		start := time.Now()
		h, tokens := setup(t, backupService{
			latestExportStatus: func() int {
				// The timeout keeps a failing test from blocking srv.Close forever.
				select {
				case <-release:
				case <-time.After(10 * time.Second):
				}
				return http.StatusOK
			},
			fullExportStatus: func() int { return http.StatusNotFound },
		})
		t.Cleanup(releaseOnce) // runs before srv.Close, which waits for the handler
		require.Less(t, time.Since(start), 5*time.Second)
		requireLatestFromAPI(t, h, tokens())
	})
}

func TestNewSyncerFromExport(t *testing.T) {
	newSyncerFromExport := func(t *testing.T, export func(w http.ResponseWriter, repoPath string)) string {
		t.Helper()
		repoPath := path.Join(t.TempDir(), "repo")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { export(w, repoPath) }))
		t.Cleanup(srv.Close)
		t.Setenv("SUPPRESS_USER_BACKUP_SERVICE_URL", srv.URL)
		s := &setup{
			log:                  logger.NOP,
			identifier:           &identity.Workspace{WorkspaceID: "workspace-1"},
			pollInterval:         config.SingleValueLoader(time.Minute),
			backupServiceTimeout: 10 * time.Second,
		}
		_, _, err := s.newSyncerFromExport(t.Context(), repoPath, "export")
		require.Error(t, err)
		return repoPath
	}

	t.Run("fetches the export before creating the repository", func(t *testing.T) {
		repoPath := newSyncerFromExport(t, func(w http.ResponseWriter, repoPath string) {
			assert.NoDirExists(t, repoPath)
			w.WriteHeader(http.StatusInternalServerError)
		})
		require.NoDirExists(t, repoPath)
	})

	t.Run("removes the repository when the restore fails", func(t *testing.T) {
		repoPath := newSyncerFromExport(t, func(w http.ResponseWriter, _ string) {
			_, _ = w.Write([]byte("invalid export"))
		})
		require.NoDirExists(t, repoPath)
	})
}

func TestFetchExport(t *testing.T) {
	t.Run("does not time out while the caller pauses between reads", func(t *testing.T) {
		const timeout = 300 * time.Millisecond
		data := bytes.Repeat([]byte("x"), 1<<20)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }))
		t.Cleanup(srv.Close)
		t.Setenv("SUPPRESS_USER_BACKUP_SERVICE_URL", srv.URL)

		body, err := fetchExport(t.Context(), "export", timeout)
		require.NoError(t, err)
		defer func() { _ = body.Close() }()
		var read int
		for range 2 {
			time.Sleep(2 * timeout) // the caller is busy, e.g. creating the repository or restoring what it read
			n, err := body.Read(make([]byte, 1024))
			require.NoError(t, err)
			read += n
		}
		rest, err := io.ReadAll(body)
		require.NoError(t, err)
		require.Equal(t, len(data), read+len(rest))
	})
}

func httpHandler(t *testing.T, dir string) http.Handler {
	t.Helper()
	srvMux := chi.NewMux()

	srvMux.Get("/workspaceConfig", getSingleTenantWorkspaceConfig)
	srvMux.Get("/full-export", func(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, path.Join(dir, "full-export")) })
	srvMux.Get("/latest-export", func(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, path.Join(dir, "latest-export")) })
	srvMux.Get("/dataplane/workspaces/{workspace_id}/regulations/suppressions", getSuppressionFromManager)

	return srvMux
}

func getSingleTenantWorkspaceConfig(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	config := backendconfig.ConfigT{
		WorkspaceID: "reg-test-workspaceId",
	}
	body, err := jsonrs.Marshal(config)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(body)
}

func getSuppressionFromManager(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	s := suppressionsResponse{
		Items: []model.Suppression{},
		Token: "_token_",
	}
	body, err := jsonrs.Marshal(s)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(body)
}

func generateTestData(t *testing.T, tmpDir string) {
	generateBackupFiles := func(t *testing.T, dir, backupFilename string, repo *badgerdb.Repository, suppressions []model.Suppression) {
		token := []byte("__token__")

		require.NoError(t, repo.Add(suppressions, token))

		f, err := os.Create(path.Join(dir, backupFilename))
		defer func() { _ = f.Close() }()
		require.NoError(t, err)
		require.NoError(t, repo.Backup(f))
	}

	repo, err := badgerdb.NewRepository(tmpDir, logger.NOP, stats.Default)
	require.NoError(t, err)

	suppressions := []model.Suppression{
		{
			Canceled:    false,
			WorkspaceID: "workspace-1",
			UserID:      "user-1",
			SourceIDs:   []string{"src-1"},
		},
		{
			Canceled:    false,
			WorkspaceID: "workspace-1",
			UserID:      "user-1",
			SourceIDs:   []string{"src-2"},
		},
	}
	generateBackupFiles(t, tmpDir, "latest-export", repo, suppressions)

	suppressions = append(suppressions, []model.Suppression{
		{
			Canceled:    false,
			WorkspaceID: "workspace-2",
			UserID:      "user-2",
			SourceIDs:   []string{"src-3"},
		},
		{
			Canceled:    false,
			WorkspaceID: "workspace-2",
			UserID:      "user-2",
			SourceIDs:   []string{"src-4"},
		},
	}...)
	generateBackupFiles(t, tmpDir, "full-export", repo, suppressions)
}

func backupDir(tmpDir string) (string, error) {
	baseDir := path.Join(tmpDir, "backup")
	err := os.MkdirAll(baseDir, 0o700)
	if err != nil {
		return "", err
	}
	return baseDir, nil
}
