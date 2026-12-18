package warehouseutils

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/awsutil"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

const (
	testLoadFile = "https://rudder-warehouse-storage.s3.amazonaws.com/ns/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz"
	testManifest = "https://rudder-warehouse-storage.s3.us-east-1.amazonaws.com/ns/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/u1/u2"
)

func TestS3ReadPolicy(t *testing.T) {
	const bucketURL = "https://rudder-warehouse-storage.s3.amazonaws.com/"

	t.Run("reads only the folders of the source", func(t *testing.T) {
		policy, err := s3ReadPolicy(
			testManifest,
			testLoadFile,
			strings.Replace(testLoadFile, "gen1", "gen2", 1),
			"https://s3.amazonaws.com/rudder-warehouse-storage/ns/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/2.csv.gz", // path style
		)
		require.NoError(t, err)
		require.JSONEq(t, `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3:ListBucket","Resource":["arn:aws:s3:::rudder-warehouse-storage"],"Condition":{"StringLike":{"s3:prefix":[
				"ns/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/*",
				"ns/rudder-warehouse-load-objects/tracks/src1/*"]}}},
			{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":[
				"arn:aws:s3:::rudder-warehouse-storage/ns/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/*",
				"arn:aws:s3:::rudder-warehouse-storage/ns/rudder-warehouse-load-objects/tracks/src1/*"]},
			{"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":["arn:aws:s3:::rudder-warehouse-storage"]},
			{"Effect":"Allow","Action":"kms:Decrypt","Resource":"*"}]}`, policy)
	})

	t.Run("the longest redshift table name fits", func(t *testing.T) {
		table := strings.Repeat("t", 127)
		_, err := s3ReadPolicy(strings.ReplaceAll(testManifest, "tracks", table), strings.ReplaceAll(testLoadFile, "tracks", table))
		require.NoError(t, err)
	})

	t.Run("refused", func(t *testing.T) {
		tooLong := make([]string, 0, 20)
		for i := range 20 {
			tooLong = append(tooLong, fmt.Sprintf("%sns/rudder-warehouse-load-objects/tracks/src%d/gen/1.csv.gz", bucketURL, i))
		}
		for name, locations := range map[string][]string{
			"no locations":      nil,
			"top of the bucket": {bucketURL + "1.csv.gz"},
			"too few folders":   {bucketURL + "rudder-warehouse-load-objects/tracks/1.csv.gz"},
			"wildcard":          {bucketURL + "*/a/b/c/1.csv.gz"},
			"escaped wildcard":  {bucketURL + "n%3Fs/a/b/c/1.csv.gz"},
			"policy variable":   {bucketURL + "${aws:userid}/a/b/c/1.csv.gz"},
			"not s3":            {"https://storage.googleapis.com/bucket/a/b/c/1.csv.gz"},
			"one of many":       {testLoadFile, "https://example.com/bucket/a/b/c/1.csv.gz"},
			"policy too long":   tooLong,
		} {
			_, err := s3ReadPolicy(locations...)
			require.Error(t, err, name)
		}
	})
}

// setScopeS3Credentials sets Warehouse.scopeS3Credentials for the test.
func setScopeS3Credentials(t *testing.T, on bool) {
	t.Helper()
	previous := scopeS3Credentials
	t.Cleanup(func() { scopeS3Credentials = previous })
	scopeS3Credentials = config.SingleValueLoader(on)
}

func TestGetTemporaryS3CredRefusesToScopeWithoutIRSA(t *testing.T) {
	setScopeS3Credentials(t, true)
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

	_, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{Config: map[string]any{"useRudderStorage": true}}, testLoadFile)
	require.ErrorIs(t, err, awsutil.ErrSessionPolicyNotApplied)
}

func TestGetTemporaryS3CredLimitsRudderStorage(t *testing.T) {
	var policy string // of the last web identity exchange
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		policy = r.FormValue("Policy")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = w.Write([]byte(`<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult>
<Credentials><AccessKeyId>id</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>
<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`))
	}))
	t.Cleanup(sts.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	for k, v := range map[string]string{ // a pod with IRSA
		"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/pod",
		"AWS_WEB_IDENTITY_TOKEN_FILE": tokenFile,
		"AWS_ENDPOINT_URL_STS":        sts.URL,
		"AWS_ACCESS_KEY_ID":           "",
		"AWS_SECRET_ACCESS_KEY":       "",
		"AWS_PROFILE":                 "",
	} {
		t.Setenv(k, v)
	}
	limited, err := s3ReadPolicy(testLoadFile)
	require.NoError(t, err)

	for on, want := range map[bool]string{true: limited, false: ""} {
		setScopeS3Credentials(t, on)
		_, _, sessionToken, err := GetTemporaryS3Cred(&backendconfig.DestinationT{Config: map[string]any{"useRudderStorage": true}}, testLoadFile)
		require.NoError(t, err)
		require.Equal(t, "token", sessionToken)
		require.Equal(t, want, policy, "scopeS3Credentials=%t", on)
	}
}

type s3TestCredentials struct{ AccessKeyID, AccessKey, Region, Bucket string }

func getS3TestCredentials(t *testing.T) (c s3TestCredentials) {
	t.Helper()
	const credentialsEnv = "TEST_S3_DATALAKE_CREDENTIALS"
	credentialsStr := os.Getenv(credentialsEnv)
	if credentialsStr == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", credentialsEnv)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), credentialsEnv)
	}
	require.NoError(t, jsonrs.Unmarshal([]byte(credentialsStr), &c))
	return c
}

func (c s3TestCredentials) client(accessKeyID, accessKey, sessionToken string) *s3v2.Client {
	return s3v2.New(s3v2.Options{
		Region:      c.Region,
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, sessionToken),
	})
}

// AWS enforces the policy: the credentials read the objects of the COPY, and nothing else of the bucket.
func TestS3ReadPolicyIntegration(t *testing.T) {
	c := getS3TestCredentials(t)
	ctx, bucket := context.Background(), aws.String(c.Bucket)
	owner := c.client(c.AccessKeyID, c.AccessKey, "")

	prefix := "test-s3-policy/" + RandHex()
	loadFile := prefix + "/rudder-warehouse-load-objects/tracks/source1/load1-tracks/1.csv.gz"
	manifest := prefix + "/rudder-redshift-manifests/source1/destination1/12-18-2026/tracks/u1/u2"
	otherKeys := []string{
		prefix + "/rudder-warehouse-load-objects/tracks/source2/load1-tracks/1.csv.gz",
		prefix + "/rudder-warehouse-load-objects/tracks/source10/load1-tracks/1.csv.gz", // source1 is a prefix of source10
		prefix + "/rudder-warehouse-load-objects/users/source1/load1-users/1.csv.gz",
		prefix + "/rudder-redshift-manifests/source2/destination1/12-18-2026/tracks/u1/u2",
	}
	for _, key := range append([]string{loadFile, manifest}, otherKeys...) {
		_, err := owner.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("data")})
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := owner.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
			require.NoError(t, err)
		})
	}

	location := fmt.Sprintf("https://%s.s3.%s.amazonaws.com/", c.Bucket, c.Region)
	policy, err := s3ReadPolicy(location+loadFile, location+manifest)
	require.NoError(t, err)
	// CI has no IRSA: GetFederationToken applies the policy to the test user as the web identity exchange does to a role.
	sts := stsv2.New(stsv2.Options{Region: c.Region, Credentials: credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.AccessKey, "")})
	output, err := sts.GetFederationToken(ctx, &stsv2.GetFederationTokenInput{
		Name: aws.String("rudder-warehouse"), Policy: aws.String(policy), DurationSeconds: aws.Int32(900),
	})
	require.NoError(t, err)
	limited := c.client(*output.Credentials.AccessKeyId, *output.Credentials.SecretAccessKey, *output.Credentials.SessionToken)

	get := func(key string) error {
		output, err := limited.GetObject(ctx, &s3v2.GetObjectInput{Bucket: bucket, Key: aws.String(key)})
		if err == nil {
			_ = output.Body.Close()
		}
		return err
	}
	list := func(prefix string) error {
		_, err := limited.ListObjectsV2(ctx, &s3v2.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String(prefix)})
		return err
	}
	requireDenied := func(err error, action string) {
		t.Helper()
		apiErr, ok := errors.AsType[smithy.APIError](err)
		require.True(t, ok, "%s: expected an API error, got %v", action, err)
		require.Equal(t, "AccessDenied", apiErr.ErrorCode(), action)
	}

	for _, key := range []string{loadFile, manifest} {
		require.NoError(t, get(key), key)
		require.NoError(t, list(path.Dir(key)+"/"), key)

		_, err := limited.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("changed")})
		requireDenied(err, "put "+key)
		_, err = limited.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
		requireDenied(err, "delete "+key)
	}
	for _, key := range otherKeys {
		requireDenied(get(key), "get "+key)
		requireDenied(list(path.Dir(key)+"/"), "list "+key)
	}
	requireDenied(list(prefix+"/"), "list the prefix")
	requireDenied(list(""), "list the bucket")
}

// Customer buckets are not limited, whether accessed with the customer's keys or RudderStack's copy user.
func TestGetTemporaryS3CredIntegration(t *testing.T) {
	c := getS3TestCredentials(t)
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", c.AccessKeyID)
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", c.AccessKey)
	setScopeS3Credentials(t, true)

	for name, destinationConfig := range map[string]map[string]any{
		"copy user":     {},
		"customer keys": {"accessKeyID": c.AccessKeyID, "accessKey": c.AccessKey},
	} {
		t.Run(name, func(t *testing.T) {
			destinationConfig["bucketName"], destinationConfig["region"] = c.Bucket, c.Region
			accessKeyID, accessKey, sessionToken, err := GetTemporaryS3Cred(&backendconfig.DestinationT{Config: destinationConfig}, testLoadFile)
			require.NoError(t, err)
			require.NotEmpty(t, sessionToken)

			_, err = c.client(accessKeyID, accessKey, sessionToken).ListObjectsV2(t.Context(), &s3v2.ListObjectsV2Input{Bucket: aws.String(c.Bucket), MaxKeys: aws.Int32(1)})
			require.NoError(t, err, "lists the whole bucket")
		})
	}
}
