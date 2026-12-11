package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	cp "github.com/rudderlabs/rudder-server/warehouse/client/controlplane"
)

func TestFetchSSHKeys(t *testing.T) {
	t.Log("running tests to fetch the ssh keys")

	testcases := []struct {
		name            string
		responseBody    string
		responseCode    int
		destinationID   string
		expectedError   error
		expectedKeyPair *cp.PublicPrivateKeyPair
	}{
		{
			name:          "fetch ssh keys returns the keys correctly",
			responseBody:  `{"publicKey": "public_key", "privateKey": "private_key"}`,
			responseCode:  http.StatusOK,
			destinationID: "id",
			expectedError: nil,
			expectedKeyPair: &cp.PublicPrivateKeyPair{
				PublicKey:  "public_key",
				PrivateKey: "private_key",
			},
		},
		{
			name:            "fetch ssh keys returns no keys found",
			responseBody:    ``,
			responseCode:    http.StatusNotFound,
			destinationID:   "id",
			expectedError:   fmt.Errorf("%w: key requested: id", cp.ErrKeyNotFound),
			expectedKeyPair: nil,
		},
		{
			name:            "fetch ssh keys fails unexpectedly",
			responseBody:    ``,
			responseCode:    http.StatusInternalServerError,
			destinationID:   "id",
			expectedError:   errors.New("invalid status code: 500"),
			expectedKeyPair: nil,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _, ok := r.BasicAuth()
				require.True(t, ok)
				require.Equal(t, http.MethodGet, r.Method)
				require.Equal(t, "application/json", r.Header.Get("Content-Type"))

				w.WriteHeader(tc.responseCode)
				_, _ = w.Write([]byte(tc.responseBody))
			}))

			defer svc.Close()

			client := cp.NewInternalClient(svc.URL, cp.BasicAuth{
				Username: "username",
				Password: "password",
			})

			keys, err := client.GetDestinationSSHKeys(ctx, tc.destinationID)
			require.Equal(t, tc.expectedError, err)
			require.Equal(t, tc.expectedKeyPair, keys)
		})
	}
}

func TestGetWorkspaceSSHKeys(t *testing.T) {
	var requestedPaths []string
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		require.True(t, ok)
		require.Equal(t, "username", username)
		require.Equal(t, "password", password)
		requestedPaths = append(requestedPaths, r.URL.Path)

		switch r.URL.Path {
		case "/dataplane/admin/workspaces/workspace-a/sshKeys":
			_, _ = w.Write([]byte(`{"publicKey": "public_key_a", "privateKey": "private_key_a"}`))
		case "/dataplane/admin/workspaces/workspace-b/sshKeys":
			_, _ = w.Write([]byte(`{"publicKey": "public_key_b", "privateKey": "private_key_b"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer svc.Close()

	client := cp.NewInternalClientWithCache(svc.URL, cp.BasicAuth{Username: "username", Password: "password"})
	ctx := context.Background()

	keys, err := client.GetWorkspaceSSHKeys(ctx, "workspace-a")
	require.NoError(t, err)
	require.Equal(t, &cp.PublicPrivateKeyPair{PublicKey: "public_key_a", PrivateKey: "private_key_a"}, keys)

	keys, err = client.GetWorkspaceSSHKeys(ctx, "workspace-b")
	require.NoError(t, err)
	require.Equal(t, &cp.PublicPrivateKeyPair{PublicKey: "public_key_b", PrivateKey: "private_key_b"}, keys)

	keys, err = client.GetWorkspaceSSHKeys(ctx, "workspace-a")
	require.NoError(t, err)
	require.Equal(t, "private_key_a", keys.PrivateKey)

	_, err = client.GetWorkspaceSSHKeys(ctx, "workspace-c")
	require.ErrorIs(t, err, cp.ErrKeyNotFound)

	_, err = client.GetWorkspaceSSHKeys(ctx, "../../sshKeys/other")
	require.ErrorIs(t, err, cp.ErrKeyNotFound)

	require.Equal(t, []string{
		"/dataplane/admin/workspaces/workspace-a/sshKeys",
		"/dataplane/admin/workspaces/workspace-b/sshKeys",
		"/dataplane/admin/workspaces/workspace-c/sshKeys",
		"/dataplane/admin/workspaces/../../sshKeys/other/sshKeys",
	}, requestedPaths, "second lookup of workspace-a is served from cache")
}
