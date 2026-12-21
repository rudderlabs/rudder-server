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
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/awsutil"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

// The policy depends on the depth of the objects, which is that of real load files and manifests.
const (
	testLoadFile = "https://bucket.s3.amazonaws.com/ns/load-objects/tracks/src1/gen1/1.csv.gz"
	testManifest = "https://bucket.s3.us-east-1.amazonaws.com/ns/manifests/src1/dst1/date/tracks/u1/u2"
)

func TestS3ReadPolicy(t *testing.T) {
	const bucketURL = "https://bucket.s3.amazonaws.com/"

	t.Run("reads only the folders of the source", func(t *testing.T) {
		policy, err := s3ReadPolicy(
			testManifest,
			testLoadFile,
			strings.Replace(testLoadFile, "gen1", "gen2", 1),
			"https://s3.amazonaws.com/bucket/ns/load-objects/tracks/src1/gen1/2.csv.gz", // path style
			"s3://bucket/ns/load-objects/tracks/src1/gen1/3.csv.gz",                     // in a redshift manifest
		)
		require.NoError(t, err)
		require.JSONEq(t, `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3:ListBucket","Resource":["arn:aws:s3:::bucket"],"Condition":{"StringLike":{"s3:prefix":[
				"ns/manifests/src1/dst1/date/tracks/*",
				"ns/load-objects/tracks/src1/*"]}}},
			{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":[
				"arn:aws:s3:::bucket/ns/manifests/src1/dst1/date/tracks/*",
				"arn:aws:s3:::bucket/ns/load-objects/tracks/src1/*"]},
			{"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":["arn:aws:s3:::bucket"]},
			{"Effect":"Allow","Action":"kms:Decrypt","Resource":"*"}]}`, policy)
	})

	t.Run("the longest redshift table name fits", func(t *testing.T) {
		// real names, because their length counts
		const bucketURL = "https://rudder-warehouse-storage.s3.amazonaws.com/namespace/"
		table, id, uuid := strings.Repeat("t", 127), strings.Repeat("i", 27), strings.Repeat("u", 36)
		_, err := s3ReadPolicy(
			fmt.Sprintf(bucketURL+"rudder-redshift-manifests/%[2]s/%[2]s/12-18-2026/%[1]s/%[3]s/%[3]s", table, id, uuid),
			fmt.Sprintf(bucketURL+"rudder-warehouse-load-objects/%[1]s/%[2]s/%[3]s-%[1]s/1.csv.gz", table, id, uuid),
		)
		require.NoError(t, err)
	})

	t.Run("refused", func(t *testing.T) {
		const noFolder = "cannot limit credentials to the folder"
		tooLong := make([]string, 0, 20)
		for i := range 20 {
			tooLong = append(tooLong, fmt.Sprintf("%sns/load-objects/tracks/src%d/gen/1.csv.gz", bucketURL, i))
		}
		for name, tc := range map[string]struct {
			locations []string
			want      string
		}{
			"no locations":      {nil, "no object locations"},
			"top of the bucket": {[]string{bucketURL + "1.csv.gz"}, noFolder},
			"too few folders":   {[]string{bucketURL + "load-objects/tracks/1.csv.gz"}, noFolder},
			"wildcard":          {[]string{bucketURL + "*/a/b/c/1.csv.gz"}, noFolder},
			"escaped wildcard":  {[]string{bucketURL + "n%3Fs/a/b/c/1.csv.gz"}, noFolder},
			"policy variable":   {[]string{bucketURL + "${aws:userid}/a/b/c/1.csv.gz"}, noFolder},
			"not s3":            {[]string{"https://storage.googleapis.com/bucket/a/b/c/1.csv.gz"}, noFolder},
			"s3 wildcard":       {[]string{"s3://bucket/*/a/b/c/1.csv.gz"}, noFolder},
			"one of many":       {[]string{testLoadFile, "https://example.com/bucket/a/b/c/1.csv.gz"}, noFolder},
			"policy too long":   {tooLong, "at most 2048 are allowed"},
		} {
			_, err := s3ReadPolicy(tc.locations...)
			require.ErrorContains(t, err, tc.want, name)
		}
	})
}

func TestGetTemporaryS3Cred(t *testing.T) {
	var action, policy string // of the last STS call
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		action, policy = r.FormValue("Action"), r.FormValue("Policy")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = fmt.Fprintf(w, `<%[1]sResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><%[1]sResult><Credentials>
<AccessKeyId>id</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>
</Credentials></%[1]sResult></%[1]sResponse>`, action)
	}))
	t.Cleanup(sts.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	for k, v := range map[string]string{ // a pod with IRSA
		"AWS_ROLE_ARN":                          "arn:aws:iam::123456789012:role/pod",
		"AWS_WEB_IDENTITY_TOKEN_FILE":           tokenFile,
		"AWS_ENDPOINT_URL_STS":                  sts.URL,
		"AWS_ACCESS_KEY_ID":                     "",
		"AWS_SECRET_ACCESS_KEY":                 "",
		"AWS_PROFILE":                           "",
		"RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID": "copyUserKey",
		"RUDDER_AWS_S3_COPY_USER_ACCESS_KEY":    "copyUserSecret",
	} {
		t.Setenv(k, v)
	}
	previous := scopeS3Credentials
	t.Cleanup(func() { scopeS3Credentials = previous })

	limited, err := s3ReadPolicy(testLoadFile)
	require.NoError(t, err)
	rudderStorage := map[string]any{"useRudderStorage": true}

	for _, tc := range []struct {
		name       string
		scope      bool
		config     map[string]any
		wantAction string
		wantPolicy string
	}{
		{"rudder storage is limited", true, rudderStorage, "AssumeRoleWithWebIdentity", limited},
		{"rudder storage with the setting off", false, rudderStorage, "AssumeRoleWithWebIdentity", ""},
		{"customer keys are not limited", true, map[string]any{"region": "us-east-1", "accessKeyID": "key", "accessKey": "secret"}, "GetSessionToken", ""},
		{"the copy user is not limited", true, map[string]any{"bucketName": "bucket"}, "GetSessionToken", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			action, policy = "", ""
			scopeS3Credentials = config.SingleValueLoader(tc.scope)
			_, _, sessionToken, err := GetTemporaryS3Cred(&backendconfig.DestinationT{Config: tc.config}, testLoadFile)
			require.NoError(t, err)
			require.Equal(t, "token", sessionToken)
			require.Equal(t, tc.wantAction, action)
			require.Equal(t, tc.wantPolicy, policy)
		})
	}

	t.Run("rudder storage without IRSA is refused", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "key") // the SDK prefers these to IRSA
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		scopeS3Credentials = config.SingleValueLoader(true)
		_, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{Config: rudderStorage}, testLoadFile)
		require.ErrorIs(t, err, awsutil.ErrSessionPolicyNotApplied)
	})
}

// AWS enforces the policy: the credentials read the objects of the COPY, and nothing else of the bucket.
func TestS3ReadPolicyIntegration(t *testing.T) {
	const credentialsEnv = "TEST_S3_DATALAKE_CREDENTIALS"
	credentialsStr := os.Getenv(credentialsEnv)
	if credentialsStr == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", credentialsEnv)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), credentialsEnv)
	}
	var c struct{ AccessKeyID, AccessKey, Region, Bucket string }
	require.NoError(t, jsonrs.Unmarshal([]byte(credentialsStr), &c))

	ctx, bucket := context.Background(), aws.String(c.Bucket)
	ownerCredentials := credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.AccessKey, "")
	owner := s3v2.New(s3v2.Options{Region: c.Region, Credentials: ownerCredentials})

	prefix := "test-s3-policy/" + RandHex()
	readKeys := []string{
		prefix + "/load-objects/tracks/source1/load1/1.csv.gz",
		prefix + "/manifests/source1/destination1/date/tracks/u1/u2",
		prefix + "/test-payload/RS/validation1/date/1.csv.gz",
	}
	otherKeys := []string{
		prefix + "/load-objects/tracks/source2/load1/1.csv.gz",
		prefix + "/load-objects/tracks/source10/load1/1.csv.gz", // source1 is a prefix of source10
		prefix + "/load-objects/users/source1/load1/1.csv.gz",
		prefix + "/manifests/source2/destination1/date/tracks/u1/u2",
		prefix + "/test-payload/RS/validation2/date/1.csv.gz",
	}
	for _, key := range slices.Concat(readKeys, otherKeys) {
		_, err := owner.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("data")})
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := owner.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
			require.NoError(t, err)
		})
	}

	policy, err := s3ReadPolicy(lo.Map(readKeys, func(key string, _ int) string {
		return fmt.Sprintf("https://%s.s3.%s.amazonaws.com/%s", c.Bucket, c.Region, key)
	})...)
	require.NoError(t, err)
	// CI has no IRSA: GetFederationToken applies the policy to the test user as the web identity exchange does to a role.
	sts := stsv2.New(stsv2.Options{Region: c.Region, Credentials: ownerCredentials})
	output, err := sts.GetFederationToken(ctx, &stsv2.GetFederationTokenInput{
		Name: aws.String("rudder-warehouse"), Policy: aws.String(policy), DurationSeconds: aws.Int32(900),
	})
	require.NoError(t, err)
	limited := s3v2.New(s3v2.Options{Region: c.Region, Credentials: credentials.NewStaticCredentialsProvider(
		*output.Credentials.AccessKeyId, *output.Credentials.SecretAccessKey, *output.Credentials.SessionToken,
	)})

	get := func(key string) error {
		output, err := limited.GetObject(ctx, &s3v2.GetObjectInput{Bucket: bucket, Key: aws.String(key)})
		if err == nil {
			_ = output.Body.Close()
		}
		return err
	}
	list := func(prefix string) (keys []string, err error) {
		output, err := limited.ListObjectsV2(ctx, &s3v2.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String(prefix)})
		if err != nil {
			return nil, err
		}
		for _, object := range output.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
		return keys, nil
	}
	requireDenied := func(err error, action string) {
		t.Helper()
		apiErr, ok := errors.AsType[smithy.APIError](err)
		require.True(t, ok, "%s: expected an API error, got %v", action, err)
		require.Equal(t, "AccessDenied", apiErr.ErrorCode(), action)
	}

	for _, key := range readKeys {
		require.NoError(t, get(key), key)
		keys, err := list(path.Dir(path.Dir(key)) + "/") // all the policy allows to list
		require.NoError(t, err, key)
		require.Equal(t, []string{key}, keys)

		_, err = limited.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("changed")})
		requireDenied(err, "put "+key)
		_, err = limited.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
		requireDenied(err, "delete "+key)
	}
	for _, key := range otherKeys {
		requireDenied(get(key), "get "+key)
		_, err := list(path.Dir(key) + "/")
		requireDenied(err, "list "+key)
	}
	for _, parent := range []string{prefix + "/", ""} { // "" is the whole bucket
		_, err := list(parent)
		requireDenied(err, "list parent "+parent)
	}
}
