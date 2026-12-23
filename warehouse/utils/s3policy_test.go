package warehouseutils

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	stsv2 "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/awsutil"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

const (
	testLoadFile = "https://bucket.s3.amazonaws.com/ns/load-objects/tracks/src1/gen1/1.csv.gz"
	testManifest = "https://bucket.s3.us-east-1.amazonaws.com/ns/manifests/src1/dst1/date/tracks/u1/u2"
)

func TestS3ReadPolicy(t *testing.T) {
	const bucketURL = "https://bucket.s3.amazonaws.com/"

	t.Run("reads only the folders of the objects", func(t *testing.T) {
		policy, err := s3ReadPolicy(
			testManifest,
			testLoadFile,
			strings.Replace(testLoadFile, "gen1", "gen2", 1),
			"https://s3.amazonaws.com/bucket/ns/load-objects/tracks/src1/gen1/2.csv.gz", // path style
		)
		require.NoError(t, err)
		require.JSONEq(t, `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket","Condition":{"StringLike":{"s3:prefix":[
				"ns/manifests/src1/dst1/date/tracks/u1*",
				"ns/load-objects/tracks/src1/gen1*",
				"ns/load-objects/tracks/src1/gen2*"]}}},
			{"Effect":"Allow","Action":"s3:GetObject","Resource":[
				"arn:aws:s3:::bucket/ns/manifests/src1/dst1/date/tracks/u1/*",
				"arn:aws:s3:::bucket/ns/load-objects/tracks/src1/gen1/*",
				"arn:aws:s3:::bucket/ns/load-objects/tracks/src1/gen2/*"]},
			{"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::bucket"},
			{"Effect":"Allow","Action":"kms:Decrypt","Resource":"*","Condition":{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com"}}}]}`, policy)
	})

	t.Run("names with wildcards and non-latin characters", func(t *testing.T) {
		policy, err := s3ReadPolicy(bucketURL + "ns/load-objects/t%2A%3F%24%C3%BC%E8%A1%A8%F0%9F%98%80/src1/gen1/1.csv.gz")
		require.NoError(t, err)
		require.NotContains(t, policy, "ü", "STS takes only Latin-1")
		var p struct{ Statement []struct{ Resource any } }
		require.NoError(t, jsonrs.Unmarshal([]byte(policy), &p))
		require.Equal(t, []any{"arn:aws:s3:::bucket/ns/load-objects/t${*}${?}${$}ü表😀/src1/gen1/*"}, p.Statement[1].Resource)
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
			"top of the bucket": {[]string{bucketURL + "1.csv.gz"}, noFolder},
			"too few folders":   {[]string{bucketURL + "tracks/1.csv.gz"}, noFolder},
			"not s3":            {[]string{"https://storage.googleapis.com/bucket/a/b/c/1.csv.gz"}, noFolder},
			"another bucket":    {[]string{testLoadFile, "https://other.s3.amazonaws.com/ns/load-objects/tracks/src1/gen1/1.csv.gz"}, noFolder},
			"one of many":       {[]string{testLoadFile, "https://example.com/bucket/a/b/c/1.csv.gz"}, noFolder},
			"policy too long":   {tooLong, "at most 2048 are allowed"},
		} {
			_, err := s3ReadPolicy(tc.locations[0], tc.locations[1:]...)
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
	sts := stsv2.New(stsv2.Options{Region: c.Region, Credentials: ownerCredentials})

	// the layouts of real load files, manifests and validation payloads
	prefix := "test-s3-policy/" + RandHex()
	loadObjects, manifests := prefix+"/rudder-warehouse-load-objects", prefix+"/rudder-redshift-manifests"
	loadFolder := loadObjects + "/tracks/source1/gen1-tracks"
	loadFiles := []string{loadFolder + "/1.csv.gz", loadFolder + "/2.csv.gz", loadFolder + "/name with spaces+plus.csv.gz"}
	manifest := manifests + "/source1/destination1/2026-12-21/tracks/u1/u1"
	payload := prefix + "/rudder-test-payload/RS/validation1/2026-12-21/1.csv.gz"
	oddFile := loadObjects + "/t*?$ü表/source1/gen1-t*?$ü表/1.csv.gz" // table names come from event names
	others := []string{
		loadObjects + "/t*?$ü表/source1/gen1-tXY$ü表/1.csv.gz", // what * and ? would match
		loadObjects + "/t*?$ü表/source1/gen1-t*Z$ü表/1.csv.gz",
		loadObjects + "/tracks/source1/gen2-tracks/1.csv.gz",  // another load of the source
		loadObjects + "/tracks/source1/gen1-tracks2/1.csv.gz", // gen1-tracks is a prefix of it
		loadObjects + "/tracks/source1/1.csv.gz",              // in the folder of the source
		loadObjects + "/tracks/source10/gen1-tracks/1.csv.gz", // source1 is a prefix of source10
		loadObjects + "/users/source1/gen1-users/1.csv.gz",    // another table
		manifests + "/source1/destination1/2026-12-21/tracks/u2/u2",
		prefix + "/rudder-test-payload/RS/validation2/2026-12-21/1.csv.gz",
	}
	virtualHosted := func(key string) string {
		return fmt.Sprintf("https://%s.s3.%s.amazonaws.com%s", c.Bucket, c.Region, (&url.URL{Path: "/" + key}).EscapedPath())
	}
	pathStyle := func(key string) string {
		return fmt.Sprintf("https://s3.%s.amazonaws.com/%s%s", c.Region, c.Bucket, (&url.URL{Path: "/" + key}).EscapedPath())
	}
	// the longest redshift names, padded until the policy is the longest s3ReadPolicy allows, as STS also limits its packed size
	table, id, uuid := strings.Repeat("t", 127), strings.Repeat("i", 27), strings.Repeat("u", 36)
	var longFile, longManifest string
	for pad := 1; ; pad++ {
		padded := prefix + "/" + strings.Repeat("p", pad)
		file := fmt.Sprintf("%s/rudder-warehouse-load-objects/%[2]s/%[3]s/%[4]s-%[2]s/1.csv.gz", padded, table, id, uuid)
		longM := fmt.Sprintf("%s/rudder-redshift-manifests/%[3]s/%[3]s/2026-12-21/%[2]s/%[4]s/%[4]s", padded, table, id, uuid)
		if _, err := s3ReadPolicy(virtualHosted(file), virtualHosted(longM)); err != nil {
			break
		}
		longFile, longManifest = file, longM
	}
	require.NotEmpty(t, longFile)
	all := slices.Concat(loadFiles, []string{manifest, payload, oddFile, longFile, longManifest}, others)
	for _, key := range all {
		_, err := owner.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("data")})
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := owner.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
			require.NoError(t, err)
		})
	}
	testCases := []struct {
		name      string
		locations []string // as the warehouse passes them
		readable  []string
	}{
		{
			name:      "copy from the folder of a sample load file",
			locations: []string{virtualHosted(loadFiles[0])},
			readable:  loadFiles,
		},
		{
			name:      "copy with a manifest",
			locations: []string{virtualHosted(loadFiles[0]), virtualHosted(manifest)},
			readable:  append(slices.Clone(loadFiles), manifest),
		},
		{
			name:      "the longest policy",
			locations: []string{virtualHosted(longFile), virtualHosted(longManifest)},
			readable:  []string{longFile, longManifest},
		},
		{
			name:      "names with wildcards and non-latin characters",
			locations: []string{virtualHosted(oddFile)},
			readable:  []string{oddFile},
		},
		{
			name:      "validation",
			locations: []string{pathStyle(payload)},
			readable:  []string{payload},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := s3ReadPolicy(tc.locations[0], tc.locations[1:]...)
			require.NoError(t, err)
			// CI has no IRSA: GetFederationToken applies the policy to the test user as the web identity exchange does to a role.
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
			list := func(folder string) (keys []string, err error) {
				output, err := limited.ListObjectsV2(ctx, &s3v2.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String(folder)})
				if err != nil {
					return nil, err
				}
				return lo.Map(output.Contents, func(object s3types.Object, _ int) string { return aws.ToString(object.Key) }), nil
			}
			requireDenied := func(err error, action string) {
				t.Helper()
				apiErr, ok := errors.AsType[smithy.APIError](err)
				require.True(t, ok, "%s: expected an API error, got %v", action, err)
				require.Equal(t, "AccessDenied", apiErr.ErrorCode(), action)
			}

			for _, key := range tc.readable {
				require.NoError(t, get(key), key)
				keys, err := list(path.Dir(key) + "/")
				require.NoError(t, err, key)
				require.ElementsMatch(t, lo.Filter(tc.readable, func(k string, _ int) bool { return path.Dir(k) == path.Dir(key) }), keys, key)
				// as snowflake lists it: names that merely start with the folder show, their contents stay denied
				keys, err = list(path.Dir(key))
				require.NoError(t, err, key)
				require.ElementsMatch(t, lo.Filter(all, func(k string, _ int) bool { return strings.HasPrefix(k, path.Dir(key)) }), keys, key)

				_, err = limited.PutObject(ctx, &s3v2.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("changed")})
				requireDenied(err, "put "+key)
				_, err = limited.DeleteObject(ctx, &s3v2.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
				requireDenied(err, "delete "+key)
			}
			for _, key := range lo.Without(all, tc.readable...) {
				requireDenied(get(key), "get "+key)
				if !lo.SomeBy(tc.readable, func(k string) bool { return strings.HasPrefix(key, path.Dir(k)) }) {
					_, err := list(path.Dir(key) + "/")
					requireDenied(err, "list "+key)
				}
			}
			// nothing but reading objects: no bucket listing, bucket settings or object ACLs
			_, err = limited.ListBuckets(ctx, &s3v2.ListBucketsInput{})
			requireDenied(err, "list buckets")
			_, err = limited.GetBucketPolicy(ctx, &s3v2.GetBucketPolicyInput{Bucket: bucket})
			requireDenied(err, "get bucket policy")
			_, err = limited.GetBucketAcl(ctx, &s3v2.GetBucketAclInput{Bucket: bucket})
			requireDenied(err, "get bucket acl")
			_, err = limited.GetObjectAcl(ctx, &s3v2.GetObjectAclInput{Bucket: bucket, Key: aws.String(tc.readable[0])})
			requireDenied(err, "get object acl")
			for _, parent := range []string{
				path.Dir(path.Dir(tc.readable[0])) + "/",
				loadObjects + "/", prefix + "/", "",
			} {
				_, err := list(parent)
				requireDenied(err, "list "+parent)
			}
		})
	}
}
