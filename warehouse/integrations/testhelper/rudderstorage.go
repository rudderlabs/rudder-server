package testhelper

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
)

// LimitRudderStorageCredentials turns Warehouse.scopeS3Credentials on for rudder storage in the given bucket.
// Tests have no IRSA, so the web identity exchange is served here by GetFederationToken, which applies the session
// policy to the test user as AWS does to a pod's role. The test fails if no policy was sent.
func LimitRudderStorageCredentials(t *testing.T, bucket, accessKeyID, accessKey string) {
	t.Helper()

	sts := stsv2.New(stsv2.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, ""),
	})
	var limited atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		policy := r.FormValue("Policy")
		if policy != "" {
			limited.Store(true)
		} else { // the service's own uploads and downloads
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
		"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/pod",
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
