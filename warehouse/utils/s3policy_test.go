package warehouseutils

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/awsutil"
	"github.com/rudderlabs/rudder-go-kit/config"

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
		if len(r.Form.Get("Policy")) > 2048 { // as STS does
			w.WriteHeader(http.StatusBadRequest)
			return
		}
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

// setScopeS3Credentials sets Warehouse.scopeS3Credentials for the test.
func setScopeS3Credentials(t *testing.T, on bool) {
	previous := scopeS3Credentials
	t.Cleanup(func() { scopeS3Credentials = previous })
	scopeS3Credentials = config.SingleValueLoader(on)
}

func TestGetTemporaryS3CredScopesRudderStackCredentials(t *testing.T) {
	setScopeS3Credentials(t, true)
	policy, err := s3ReadPolicy(testLoadFile)
	require.NoError(t, err)
	rudderStorage := &backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"useRudderStorage": true}}

	t.Run("rudder storage on irsa: the web identity exchange carries the policy", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		irsa(t)

		keyID, _, token, err := GetTemporaryS3Cred(rudderStorage, testLoadFile)
		require.NoError(t, err)
		require.Equal(t, "AssumeRoleWithWebIdentity", keyID)
		require.Equal(t, "token", token)
		require.Equal(t, []stsCall{{"AssumeRoleWithWebIdentity", policy}}, sts.recorded())
	})

	t.Run("rudder storage on anything but irsa is refused", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("AWS_ACCESS_KEY_ID", "ASIAENV")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_SESSION_TOKEN", "unscoped")

		_, _, _, err := GetTemporaryS3Cred(rudderStorage, testLoadFile)
		require.ErrorIs(t, err, awsutil.ErrSessionPolicyNotApplied)
		require.Empty(t, sts.recorded())
	})

	t.Run("the shared copy user: a federation token carries the policy", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", "AKIACOPY")
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", "secret")

		keyID, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"bucketName": "customer"}}, testLoadFile)
		require.NoError(t, err)
		require.Equal(t, "GetFederationToken", keyID)
		require.Equal(t, []stsCall{{"GetFederationToken", policy}}, sts.recorded())
	})

	t.Run("the customer's own keys are not scoped", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)

		keyID, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{ID: "dst1", Config: map[string]any{
			"bucketName": "customer", "region": "us-east-1", "accessKeyID": "AKIACUSTOMER", "accessKey": "secret",
		}}, "s3://customer/at-the-top.csv.gz") // cannot be limited, which must not matter
		require.NoError(t, err)
		require.Equal(t, "GetSessionToken", keyID)
		require.Equal(t, []stsCall{{"GetSessionToken", ""}}, sts.recorded())
	})

	t.Run("no read locations are refused for rudderstack credentials", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		irsa(t)

		_, _, _, err := GetTemporaryS3Cred(rudderStorage)
		require.Error(t, err)
		require.Empty(t, sts.recorded())
	})
}

// While the setting is off every credential is minted as it was before it existed.
func TestGetTemporaryS3CredUnscoped(t *testing.T) {
	setScopeS3Credentials(t, false)
	rudderStorage := &backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"useRudderStorage": true}}
	const unscopable = "s3://b/at-the-top.csv.gz"

	t.Run("rudder storage on irsa", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		irsa(t)

		keyID, _, _, err := GetTemporaryS3Cred(rudderStorage, unscopable)
		require.NoError(t, err)
		require.Equal(t, "AssumeRoleWithWebIdentity", keyID)
		require.Equal(t, []stsCall{{"AssumeRoleWithWebIdentity", ""}}, sts.recorded())
	})

	t.Run("rudder storage with temporary credentials in the environment", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("AWS_ACCESS_KEY_ID", "ASIAENV")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_SESSION_TOKEN", "envToken")

		keyID, _, token, err := GetTemporaryS3Cred(rudderStorage, unscopable)
		require.NoError(t, err)
		require.Equal(t, "ASIAENV", keyID)
		require.Equal(t, "envToken", token)
		require.Empty(t, sts.recorded())
	})

	t.Run("the shared copy user", func(t *testing.T) {
		sts := newFakeSTS(t)
		awsEnv(t, sts.URL)
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", "AKIACOPY")
		t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", "secret")

		keyID, _, _, err := GetTemporaryS3Cred(&backendconfig.DestinationT{ID: "dst1", Config: map[string]any{"bucketName": "customer"}}, unscopable)
		require.NoError(t, err)
		require.Equal(t, "GetSessionToken", keyID)
		require.Equal(t, []stsCall{{"GetSessionToken", ""}}, sts.recorded())
	})
}
