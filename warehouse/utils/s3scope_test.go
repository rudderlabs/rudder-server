package warehouseutils

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

const (
	testLoadFile = "https://rudder-warehouse-storage.s3.amazonaws.com/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz"
	testManifest = "https://rudder-warehouse-storage.s3.us-east-1.amazonaws.com/hostedmtedmt/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/u1/u2"
)

func TestNewS3ReadScope(t *testing.T) {
	t.Run("location forms", func(t *testing.T) {
		for _, location := range []string{
			testLoadFile, // virtual-hosted
			"https://s3.amazonaws.com/rudder-warehouse-storage/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz", // path style
			"s3://rudder-warehouse-storage/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz",
			"s3a://rudder-warehouse-storage/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz",
			"http://minio:9000/rudder-warehouse-storage/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/1.csv.gz", // S3-compatible endpoint
		} {
			scope, err := NewS3ReadScope(location)
			require.NoError(t, err, location)
			require.Equal(t, map[string][]string{
				"rudder-warehouse-storage": {"hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks"},
			}, scope.folders, location)
		}
	})

	t.Run("refused", func(t *testing.T) {
		for _, locations := range [][]string{
			nil,
			{"s3://rudder-warehouse-storage/at-the-top.csv.gz"}, // would grant the whole bucket
			{"s3://rudder-warehouse-storage/"},
			{"s3://rudder-warehouse-storage/hostedmtedmt/*/x.csv.gz"},
			{"s3://rudder-warehouse-storage/hostedmt?dmt/f/x.csv.gz"},  // ? is a wildcard in IAM too
			{"s3://rudder-warehouse-storage/${aws:userid}/f/x.csv.gz"}, // policy variable
			{"gs://bucket/folder/x.csv.gz"},
			{"https://example.com/bucket"},          // no key
			{"https://example.com/bucket/x.csv.gz"}, // not in a folder
		} {
			_, err := NewS3ReadScope(locations...)
			require.Error(t, err, locations)
		}
	})

	t.Run("policy reads only the folders of the objects", func(t *testing.T) {
		scope, err := NewS3ReadScope(testManifest, testLoadFile, testLoadFile)
		require.NoError(t, err)
		policy, err := scope.policy()
		require.NoError(t, err)

		statements := gjson.Get(policy, "Statement").Array()
		require.Len(t, statements, 4)
		require.JSONEq(t, `{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::rudder-warehouse-storage"],
			"Condition":{"StringLike":{"s3:prefix":[
				"hostedmtedmt/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/u1",
				"hostedmtedmt/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/u1/*",
				"hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks",
				"hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/*"]}}}`, statements[0].Raw)
		require.JSONEq(t, `{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":[
			"arn:aws:s3:::rudder-warehouse-storage/hostedmtedmt/rudder-redshift-manifests/src1/dst1/12-16-2026/tracks/u1/*",
			"arn:aws:s3:::rudder-warehouse-storage/hostedmtedmt/rudder-warehouse-load-objects/tracks/src1/gen1-tracks/*"]}`, statements[1].Raw)
		require.JSONEq(t, `{"Effect":"Allow","Action":["s3:GetBucketLocation"],"Resource":["arn:aws:s3:::rudder-warehouse-storage"]}`, statements[2].Raw)
		require.JSONEq(t, `{"Effect":"Allow","Action":["kms:Decrypt"],"Resource":["*"]}`, statements[3].Raw)
		require.NotContains(t, policy, `"arn:aws:s3:::rudder-warehouse-storage/*"`)
	})

	t.Run("many folders narrow to their parents, which stay per source", func(t *testing.T) {
		var locations []string
		for i := range maxS3ScopeFolders + 1 {
			locations = append(locations, fmt.Sprintf("s3://b/ns/rudder-warehouse-load-objects/tracks/src1/gen%d-tracks/1.csv.gz", i))
		}
		scope, err := NewS3ReadScope(locations...)
		require.NoError(t, err)
		policy, err := scope.policy()
		require.NoError(t, err)
		require.Equal(t, `["arn:aws:s3:::b/ns/rudder-warehouse-load-objects/tracks/src1/*"]`, gjson.Get(policy, "Statement.1.Resource").Raw)
	})

	t.Run("too many folders even after narrowing", func(t *testing.T) {
		var locations []string
		for i := range maxS3ScopeFolders + 1 {
			locations = append(locations, fmt.Sprintf("s3://b/ns/src%d/gen/1.csv.gz", i))
		}
		scope, err := NewS3ReadScope(locations...)
		require.NoError(t, err)
		_, err = scope.policy()
		require.Error(t, err)
	})
}

// fakeSTS records the action and Policy of each STS call and answers it with credentials whose access key ID
// names the action.
type fakeSTS struct {
	*httptest.Server
	mu    sync.Mutex
	calls []stsCall
}

type stsCall struct{ action, policy string }

func newFakeSTS(t *testing.T) *fakeSTS {
	f := &fakeSTS{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		action := r.Form.Get("Action")
		f.mu.Lock()
		f.calls = append(f.calls, stsCall{action, r.Form.Get("Policy")})
		f.mu.Unlock()
		w.Header().Set("Content-Type", "text/xml")
		_, _ = w.Write([]byte(`<` + action + `Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><` + action + `Result>
<Credentials><AccessKeyId>` + action + `</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>
<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></` + action + `Result></` + action + `Response>`))
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeSTS) recorded() []stsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]stsCall(nil), f.calls...)
}

// awsEnv clears the AWS environment and sends STS calls to stsURL.
func awsEnv(t *testing.T, stsURL string) {
	dir := t.TempDir()
	for k, v := range map[string]string{
		"AWS_ENDPOINT_URL_STS":                  stsURL,
		"AWS_ROLE_ARN":                          "",
		"AWS_WEB_IDENTITY_TOKEN_FILE":           "",
		"AWS_PROFILE":                           "",
		"AWS_ACCESS_KEY_ID":                     "",
		"AWS_SECRET_ACCESS_KEY":                 "",
		"AWS_SESSION_TOKEN":                     "",
		"AWS_CONFIG_FILE":                       filepath.Join(dir, "none"),
		"AWS_SHARED_CREDENTIALS_FILE":           filepath.Join(dir, "none"),
		"AWS_EC2_METADATA_DISABLED":             "true",
		"RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID": "",
		"RUDDER_AWS_S3_COPY_USER_ACCESS_KEY":    "",
	} {
		t.Setenv(k, v)
	}
}

func irsa(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("IRSA"), 0o600))
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::422074288268:role/data-plane-service-account")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)
}

func TestGetTemporaryS3CredScopesRudderStackCredentials(t *testing.T) {
	scope, err := NewS3ReadScope(testLoadFile)
	require.NoError(t, err)
	policy, err := scope.policy()
	require.NoError(t, err)
	rudderStorage := &backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"useRudderStorage": true}}

	t.Run("rudder storage on irsa: the web identity exchange carries the policy", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		irsa(t)

		keyID, _, token, err := GetTemporaryS3Cred(rudderStorage, scope)
		require.NoError(t, err)
		require.Equal(t, "AssumeRoleWithWebIdentity", keyID)
		require.Equal(t, "token", token)
		require.Equal(t, []stsCall{{"AssumeRoleWithWebIdentity", policy}}, sts.recorded())
	})

	t.Run("rudder storage with keys in the environment: a federation token carries the policy", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIAENV")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

		keyID, _, _, err := GetTemporaryS3Cred(rudderStorage, scope)
		require.NoError(t, err)
		require.Equal(t, "GetFederationToken", keyID)
		require.Equal(t, []stsCall{{"GetFederationToken", policy}}, sts.recorded())
	})

	t.Run("rudder storage with temporary credentials that are not irsa is refused", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("AWS_ACCESS_KEY_ID", "ASIAENV")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_SESSION_TOKEN", "unscoped")

		_, _, _, err := GetTemporaryS3Cred(rudderStorage, scope)
		require.Error(t, err)
		require.Empty(t, sts.recorded())
	})

	t.Run("the shared copy user: a federation token carries the policy", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", "AKIACOPY")
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", "secret")

		keyID, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"bucketName": "customer"}}, scope)
		require.NoError(t, err)
		require.Equal(t, "GetFederationToken", keyID)
		require.Equal(t, []stsCall{{"GetFederationToken", policy}}, sts.recorded())
	})

	t.Run("the customer's own keys are not scoped", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)

		keyID, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{ID: "dst1", Config: map[string]any{
			"bucketName": "customer", "region": "us-east-1", "accessKeyID": "AKIACUSTOMER", "accessKey": "secret",
		}}, scope)
		require.NoError(t, err)
		require.Equal(t, "GetSessionToken", keyID)
		require.Equal(t, []stsCall{{"GetSessionToken", ""}}, sts.recorded())
	})

	t.Run("an empty scope is refused for rudderstack credentials", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		irsa(t)

		_, _, _, err := GetTemporaryS3Cred(rudderStorage, S3ReadScope{})
		require.Error(t, err)
		require.Empty(t, sts.recorded())
	})
}
