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
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/dataplane/admin/workspaces/workspace-a/sshKeys" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"publicKey": "public_key_a", "privateKey": "private_key_a"}`))
	}))
	defer svc.Close()

	client := cp.NewInternalClient(svc.URL, cp.BasicAuth{Username: "username", Password: "password"})

	keys, err := client.GetWorkspaceSSHKeys(context.Background(), "workspace-a")
	require.NoError(t, err)
	require.Equal(t, &cp.PublicPrivateKeyPair{PublicKey: "public_key_a", PrivateKey: "private_key_a"}, keys)

	_, err = client.GetWorkspaceSSHKeys(context.Background(), "workspace-b")
	require.ErrorIs(t, err, cp.ErrKeyNotFound)
}

func TestGetWorkspaceSSHKeysEscapesWorkspaceID(t *testing.T) {
	var gotPath string
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.EscapedPath()
		w.WriteHeader(http.StatusNotFound)
	}))
	defer svc.Close()

	client := cp.NewInternalClient(svc.URL, cp.BasicAuth{Username: "username", Password: "password"})
	_, err := client.GetWorkspaceSSHKeys(context.Background(), "../sshKeys/key-123?")
	require.ErrorIs(t, err, cp.ErrKeyNotFound)
	require.Equal(t, "/dataplane/admin/workspaces/..%2FsshKeys%2Fkey-123%3F/sshKeys", gotPath)
}
