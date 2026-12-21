package testhelper

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
)

// LimitRudderStorageCredentials turns Warehouse.scopeS3Credentials on for rudder storage in the given bucket.
//
// It needs IRSA, which tests do not have. So the web identity exchange is served here, with GetFederationToken: AWS
// applies the session policy to the test user as it does to the role of a pod. The test fails if no policy was sent.
func LimitRudderStorageCredentials(t *testing.T, bucket, accessKeyID, accessKey string) {
	t.Helper()

	// the service's own uploads and downloads are not limited
	const fullAccess = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`

	client := stsv2.New(stsv2.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, ""),
	})
	var limited atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if action := r.FormValue("Action"); action != "AssumeRoleWithWebIdentity" {
			http.Error(w, "unexpected action "+action, http.StatusBadRequest)
			return
		}
		policy := r.FormValue("Policy")
		if policy != "" {
			limited.Add(1)
		} else {
			policy = fullAccess
		}
		output, err := client.GetFederationToken(r.Context(), &stsv2.GetFederationTokenInput{
			Name: aws.String("rudder-warehouse"), Policy: aws.String(policy), DurationSeconds: aws.Int32(3600),
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>%s</AccessKeyId><SecretAccessKey>%s</SecretAccessKey><SessionToken>%s</SessionToken><Expiration>%s</Expiration>
</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`,
			*output.Credentials.AccessKeyId, *output.Credentials.SecretAccessKey, *output.Credentials.SessionToken,
			output.Credentials.Expiration.Format("2006-01-02T15:04:05Z"),
		)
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

	// Not through the environment, which is only read when the setting is first registered. Set reads all settings
	// again, so the defaults of BootstrapSvc must be there both times, or the services of later tests lose them.
	enhanceWithDefaultEnvs(t)
	config.Set("Warehouse.scopeS3Credentials", true)
	t.Cleanup(func() {
		config.Set("Warehouse.scopeS3Credentials", false)
		if !t.Failed() {
			require.Positive(t, limited.Load(), "no credentials were limited")
		}
	})
}
