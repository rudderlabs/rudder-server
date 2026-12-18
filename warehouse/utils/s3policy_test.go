package warehouseutils

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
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

func TestGetTemporaryS3CredIntegration(t *testing.T) {
	const credentialsEnv = "TEST_S3_DATALAKE_CREDENTIALS"
	credentialsStr := os.Getenv(credentialsEnv)
	if credentialsStr == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", credentialsEnv)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), credentialsEnv)
	}
	var testCredentials struct{ AccessKeyID, AccessKey, Region, Bucket string }
	require.NoError(t, jsonrs.Unmarshal([]byte(credentialsStr), &testCredentials))
	bucket := aws.String(testCredentials.Bucket)

	newClient := func(accessKeyID, accessKey, sessionToken string) *s3v2.Client {
		return s3v2.New(s3v2.Options{
			Region:      testCredentials.Region,
			Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, accessKey, sessionToken),
		})
	}
	owner := newClient(testCredentials.AccessKeyID, testCredentials.AccessKey, "")

	ctx := context.Background()
	prefix := "test-s3-policy/" + RandHex()
	loadFile := prefix + "/rudder-warehouse-load-objects/tracks/source1/load1-tracks/1.csv.gz"
	manifest := prefix + "/rudder-redshift-manifests/source1/2026-12-18/tracks/manifest1"
	otherKeys := []string{
		prefix + "/rudder-warehouse-load-objects/tracks/source2/load1-tracks/1.csv.gz",
		prefix + "/rudder-warehouse-load-objects/tracks/source10/load1-tracks/1.csv.gz", // source1 is a prefix of source10
		prefix + "/rudder-warehouse-load-objects/users/source1/load1-users/1.csv.gz",
		prefix + "/rudder-redshift-manifests/source2/2026-12-18/tracks/manifest1",
	}
	for _, key := range append([]string{loadFile, manifest}, otherKeys...) {
		_, err := owner.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("data")})
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := owner.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
			require.NoError(t, err)
		})
	}

	get := func(c *s3v2.Client, key string) error {
		output, err := c.GetObject(ctx, &s3v2.GetObjectInput{Bucket: bucket, Key: aws.String(key)})
		if err == nil {
			_ = output.Body.Close()
		}
		return err
	}
	list := func(c *s3v2.Client, prefix string) error {
		_, err := c.ListObjectsV2(ctx, &s3v2.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String(prefix)})
		return err
	}
	requireDenied := func(t *testing.T, err error) {
		t.Helper()
		apiErr, ok := errors.AsType[smithy.APIError](err)
		require.True(t, ok, "expected an API error, got %v", err)
		require.Equal(t, "AccessDenied", apiErr.ErrorCode())
	}

	// The test user stands in for the copy user: the destination has neither a role nor keys.
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", testCredentials.AccessKeyID)
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", testCredentials.AccessKey)
	copyUser := map[string]any{"bucketName": testCredentials.Bucket, "region": testCredentials.Region}
	customerKeys := map[string]any{
		"bucketName": testCredentials.Bucket, "region": testCredentials.Region,
		"accessKeyID": testCredentials.AccessKeyID, "accessKey": testCredentials.AccessKey,
	}
	mint := func(t *testing.T, destinationConfig map[string]any) *s3v2.Client {
		t.Helper()
		location := fmt.Sprintf("https://%s.s3.%s.amazonaws.com/", testCredentials.Bucket, testCredentials.Region)
		accessKeyID, accessKey, sessionToken, err := GetTemporaryS3Cred(
			&backendconfig.DestinationT{Config: destinationConfig}, location+loadFile, location+manifest,
		)
		require.NoError(t, err)
		require.NotEmpty(t, sessionToken)
		return newClient(accessKeyID, accessKey, sessionToken)
	}

	t.Run("scoped copy user credentials only read the source's folders", func(t *testing.T) {
		setScopeS3Credentials(t, true)
		scoped := mint(t, copyUser)

		for _, key := range []string{loadFile, manifest} {
			require.NoError(t, get(scoped, key), key)
			require.NoError(t, list(scoped, path.Dir(key)+"/"), key)

			_, err := scoped.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("changed")})
			requireDenied(t, err)
			_, err = scoped.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
			requireDenied(t, err)
		}
		for _, key := range otherKeys {
			requireDenied(t, get(scoped, key))
			requireDenied(t, list(scoped, path.Dir(key)+"/"))
		}
		requireDenied(t, list(scoped, prefix+"/"))
		requireDenied(t, list(scoped, "")) // the whole bucket
	})

	t.Run("the customer's own keys are never scoped", func(t *testing.T) {
		setScopeS3Credentials(t, true)
		require.NoError(t, get(mint(t, customerKeys), otherKeys[0]))
	})

	t.Run("nothing is scoped while the setting is off", func(t *testing.T) {
		setScopeS3Credentials(t, false)
		require.NoError(t, get(mint(t, copyUser), otherKeys[0]))
	})
}
