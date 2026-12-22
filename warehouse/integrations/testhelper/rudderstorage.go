package testhelper

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// LimitRudderStorageCredentials turns Warehouse.scopeS3Credentials on for rudder storage in the given bucket.
// In GitHub Actions with WAREHOUSE_STORAGE_TEST_ROLE_ARN set, the web identity exchange goes to STS with a GitHub
// token, as a pod's goes with its service account token. Elsewhere tests have no web identity, so it is served here
// by GetFederationToken, which applies the session policy to the test user as AWS does to a role. The test fails if no
// policy was sent.
func LimitRudderStorageCredentials(t *testing.T, bucket, accessKeyID, accessKey string) {
	t.Helper()

	roleARN, githubTokenURL := os.Getenv("WAREHOUSE_STORAGE_TEST_ROLE_ARN"), os.Getenv("ACTIONS_ID_TOKEN_REQUEST_URL")
	webIdentity := roleARN != "" && githubTokenURL != ""
	if os.Getenv("GITHUB_ACTIONS") == "true" && !webIdentity {
		t.Fatal("GitHub Actions needs WAREHOUSE_STORAGE_TEST_ROLE_ARN and id-token: write to exchange a GitHub token with STS")
	}

	sts := stsv2.New(stsv2.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, ""),
	})
	var limited atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		policy := r.FormValue("Policy")
		if policy != "" {
			limited.Store(true)
		}
		if webIdentity {
			response, err := stsWithGitHubToken(t.Context(), githubTokenURL, r.PostForm)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer func() { _ = response.Body.Close() }()
			w.Header().Set("Content-Type", response.Header.Get("Content-Type"))
			w.WriteHeader(response.StatusCode)
			_, _ = io.Copy(w, response.Body)
			return
		}
		if policy == "" { // the service's own uploads and downloads
			policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		}
		output, err := sts.GetFederationToken(r.Context(), &stsv2.GetFederationTokenInput{
			Name: aws.String("rudder-warehouse"), Policy: aws.String(policy),
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		c := output.Credentials
		w.Header().Set("Content-Type", "text/xml")
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>%s</AccessKeyId><SecretAccessKey>%s</SecretAccessKey><SessionToken>%s</SessionToken><Expiration>%s</Expiration>
</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`,
			*c.AccessKeyId, *c.SecretAccessKey, *c.SessionToken, c.Expiration.UTC().Format(time.RFC3339))
	}))
	t.Cleanup(server.Close)

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	for k, v := range map[string]string{
		"AWS_ROLE_ARN":                lo.Ternary(webIdentity, roleARN, "arn:aws:iam::123456789012:role/pod"),
		"AWS_WEB_IDENTITY_TOKEN_FILE": tokenFile,
		"AWS_ENDPOINT_URL_STS":        server.URL,
		"AWS_ACCESS_KEY_ID":           "", // the SDK prefers these to IRSA
		"AWS_SECRET_ACCESS_KEY":       "",
		"AWS_SESSION_TOKEN":           "",
		"RUDDER_WAREHOUSE_BUCKET":     bucket,
	} {
		t.Setenv(k, v)
	}

	// The environment is only read when a setting is registered. Set reloads every setting, so the service defaults
	// must be set, or later tests' services lose them.
	enhanceWithDefaultEnvs(t)
	config.Set("Warehouse.scopeS3Credentials", true)
	t.Cleanup(func() {
		config.Set("Warehouse.scopeS3Credentials", false)
		if !t.Failed() {
			require.True(t, limited.Load(), "no credentials were limited")
		}
	})
}

// stsWithGitHubToken sends a web identity exchange on to STS with a fresh GitHub token, as those last minutes only.
func stsWithGitHubToken(ctx context.Context, githubTokenURL string, exchange url.Values) (*http.Response, error) {
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, githubTokenURL+"&audience=sts.amazonaws.com", http.NoBody)
	request.Header.Set("Authorization", "Bearer "+os.Getenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN"))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("requesting github token: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	var githubToken struct{ Value string }
	if err := jsonrs.NewDecoder(response.Body).Decode(&githubToken); err != nil {
		return nil, fmt.Errorf("reading github token: status %d: %w", response.StatusCode, err)
	}

	exchange.Set("WebIdentityToken", githubToken.Value)
	request, _ = http.NewRequestWithContext(ctx, http.MethodPost, "https://sts.amazonaws.com/", strings.NewReader(exchange.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return http.DefaultClient.Do(request)
}
