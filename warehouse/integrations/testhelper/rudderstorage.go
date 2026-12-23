package testhelper

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// LimitRudderStorageCredentials turns Warehouse.scopeS3Credentials on for rudder storage in the given bucket.
// Tests have no IRSA, so the web identity exchange is served here by GetFederationToken, which applies the session
// policy to the test user as AWS does to a pod's role. The test fails if no policy was sent, or if one lets a COPY
// read a folder holding other folders: a warehouse passed a folder where a file was due, which widens the policy.
func LimitRudderStorageCredentials(t *testing.T, bucket, accessKeyID, accessKey string) {
	t.Helper()

	sts := stsv2.New(stsv2.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, ""),
	})
	var limited atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		policy := r.FormValue("Policy")
		scoped := policy != ""
		if !scoped { // the service's own uploads and downloads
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
		if scoped {
			limited.Store(true)
			if err := readsLeafFoldersOnly(r.Context(), bucket, policy, c.AccessKeyId, c.SecretAccessKey, c.SessionToken); err != nil {
				t.Errorf("limited credentials: %v", err)
			}
		}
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
		"AWS_PROFILE":                 "", // a profile also wins over IRSA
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

// readsLeafFoldersOnly lists, with the limited credentials, every folder the policy lets them list.
func readsLeafFoldersOnly(ctx context.Context, bucket, policy string, accessKeyID, accessKey, sessionToken *string) error {
	var p struct {
		Statement []struct {
			Condition struct {
				StringLike struct {
					Prefix []string `json:"s3:prefix"`
				}
			}
		}
	}
	if err := jsonrs.Unmarshal([]byte(policy), &p); err != nil {
		return fmt.Errorf("parsing the policy: %w", err)
	}
	limited := s3v2.New(s3v2.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(*accessKeyID, *accessKey, *sessionToken),
	})
	location, err := limited.GetBucketLocation(ctx, &s3v2.GetBucketLocationInput{Bucket: aws.String(bucket)})
	if err != nil {
		return fmt.Errorf("getting the bucket region: %w", err)
	}
	if region := string(location.LocationConstraint); region != "" {
		limited = s3v2.New(limited.Options(), func(o *s3v2.Options) { o.Region = region })
	}
	var prefixes []string // from any statement, as their order is s3ReadPolicy's choice
	for _, statement := range p.Statement {
		prefixes = append(prefixes, statement.Condition.StringLike.Prefix...)
	}
	if len(prefixes) == 0 {
		return errors.New("the policy names no folder to list")
	}
	for _, prefix := range prefixes {
		folder := strings.TrimSuffix(prefix, "*") + "/"
		output, err := limited.ListObjectsV2(ctx, &s3v2.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(folder), Delimiter: aws.String("/")})
		if err != nil {
			return fmt.Errorf("listing %s: %w", folder, err)
		}
		if len(output.Contents) == 0 || len(output.CommonPrefixes) > 0 {
			return fmt.Errorf("%s holds %d files and %d folders, but a COPY reads a folder of files only", folder, len(output.Contents), len(output.CommonPrefixes))
		}
	}
	return nil
}
