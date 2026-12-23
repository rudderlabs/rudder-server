//go:generate mockgen -destination=../../../mocks/services/streammanager/googlecloudfunction/mock_googlecloudfunction.go -package mock_googlecloudfunction github.com/rudderlabs/rudder-server/services/streammanager/googlecloudfunction GoogleCloudFunctionClient

package googlecloudfunction

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/idtoken"
	"google.golang.org/api/impersonate"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/httputil"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
)

// cloudPlatformScope lets the federated token call the IAM Credentials API to mint ID tokens.
const cloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"

type Config struct {
	Credentials           string        `json:"credentials"`
	RequireAuthentication bool          `json:"requireAuthentication"`
	FunctionUrl           string        `json:"googleCloudFunctionUrl"`
	Token                 *oauth2.Token `json:"token"`
	TokenCreatedAt        time.Time     `json:"tokenCreatedAt"`
	TokenTimeout          time.Duration `json:"tokenTimeout"`

	// Workload identity federation: Cloud Run functions only accept ID tokens, which federated identities
	// cannot mint, so the federated token always impersonates the target service account.
	AuthMethod                           string `json:"authMethod"`
	WorkloadIdentityProjectNumber        string `json:"workloadIdentityProjectNumber"`
	WorkloadIdentityPoolID               string `json:"workloadIdentityPoolId"`
	WorkloadIdentityProviderID           string `json:"workloadIdentityProviderId"`
	WorkloadIdentityTargetServiceAccount string `json:"workloadIdentityTargetServiceAccount"`
}

func (config *Config) usesWorkloadIdentity() bool {
	return config.RequireAuthentication && config.AuthMethod == googleutil.AuthMethodWorkloadIdentityFederation
}

func (config *Config) shouldGenerateToken() bool {
	if !config.RequireAuthentication {
		return false
	}
	if config.Token == nil {
		return true
	}
	return time.Since(config.TokenCreatedAt) > config.TokenTimeout
}

// generateToken mints a new ID token. impersonationClient is only used with workload identity federation.
func (config *Config) generateToken(ctx context.Context, client GoogleCloudFunctionClient, impersonationClient *http.Client) error {
	var token *oauth2.Token
	var err error
	if config.usesWorkloadIdentity() {
		token, err = client.GetImpersonatedToken(ctx, config.FunctionUrl, config.WorkloadIdentityTargetServiceAccount, option.WithHTTPClient(impersonationClient))
	} else {
		confCreds := []byte(config.Credentials)
		if err := googleutil.CompatibleServiceAccountJSON(confCreds); err != nil {
			return fmt.Errorf("incompatible credentials: %w", err)
		}
		token, err = client.GetToken(ctx, config.FunctionUrl, option.WithAuthCredentialsJSON(option.ServiceAccount, confCreds))
	}
	if err != nil {
		return err
	}
	config.Token = token
	config.TokenCreatedAt = time.Now()
	return nil
}

var pkgLogger logger.Logger

func Init() {
	pkgLogger = logger.NewLogger().Child("streammanager").Child("GoogleCloudFunction")
}

func init() {
	Init()
}

type GoogleCloudFunctionProducer struct {
	client     GoogleCloudFunctionClient
	config     *Config
	httpClient *http.Client

	impersonationClient *http.Client // workload identity federation: sends generateIdToken with the federated token
	tokenRequestTimeout config.ValueLoader[time.Duration]
	tokenMu             sync.Mutex // guards config.Token and config.TokenCreatedAt across concurrent Produce calls
}

type GoogleCloudFunctionClient interface {
	GetToken(ctx context.Context, functionUrl string, opts ...option.ClientOption) (*oauth2.Token, error)
	// GetImpersonatedToken mints an ID token for the function URL as targetServiceAccount through the IAM Credentials API.
	GetImpersonatedToken(ctx context.Context, functionUrl, targetServiceAccount string, opts ...option.ClientOption) (*oauth2.Token, error)
}

type GoogleCloudFunctionClientImpl struct{}

func (c *GoogleCloudFunctionClientImpl) GetToken(ctx context.Context, functionUrl string, opts ...option.ClientOption) (*oauth2.Token, error) {
	ts, err := idtoken.NewTokenSource(ctx, functionUrl, opts...)
	if err != nil {
		pkgLogger.Errorn("failed to create NewTokenSource", obskit.Error(err))
		return nil, err
	}

	// Get the ID token, to make an authenticated call to the target audience.
	return ts.Token()
}

func (c *GoogleCloudFunctionClientImpl) GetImpersonatedToken(ctx context.Context, functionUrl, targetServiceAccount string, opts ...option.ClientOption) (*oauth2.Token, error) {
	ts, err := impersonate.IDTokenSource(ctx, impersonate.IDTokenConfig{
		Audience:        functionUrl,
		TargetPrincipal: targetServiceAccount,
		IncludeEmail:    true,
	}, opts...)
	if err != nil {
		return nil, err
	}
	return ts.Token()
}

func getFunctionConfig(fnConfig Config) *Config {
	fnConfig.TokenTimeout = config.GetDurationVar(55, time.Minute, "google.cloudfunction.token.timeout")
	return &fnConfig
}

// NewProducer creates a producer based on destination config
func NewProducer(destination *backendconfig.DestinationT, _ common.Opts) (*GoogleCloudFunctionProducer, error) {
	var fnConfig Config
	jsonConfig, err := jsonrs.Marshal(destination.Config)
	if err != nil {
		return nil, fmt.Errorf("[GoogleCloudFunction] Error while marshalling destination config: %w", err)
	}
	err = jsonrs.Unmarshal(jsonConfig, &fnConfig)
	if err != nil {
		return nil, fmt.Errorf("[GoogleCloudFunction] Error in GoogleCloudFunction while unmarshalling destination config: %w", err)
	}

	client := &GoogleCloudFunctionClientImpl{}
	destConfig := getFunctionConfig(fnConfig)

	transport, err := privateip.NewTransport(config.Default, destination.DestinationDefinition.Name)
	if err != nil {
		return nil, fmt.Errorf("[GoogleCloudFunction] creating transport: %w", err)
	}

	tokenRequestTimeout := config.GetReloadableDurationVar(10, time.Second, "google.cloudfunction.token.requestTimeout")
	var impersonationClient *http.Client
	if destConfig.usesWorkloadIdentity() {
		if destConfig.WorkloadIdentityTargetServiceAccount == "" {
			return nil, fmt.Errorf("[GoogleCloudFunction] workload identity federation: target service account is required")
		}
		// the federated token is refreshed on this background context, so bound its Google STS exchange
		ctx := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Timeout: tokenRequestTimeout.Load()})
		roleARN, region := misc.GetRudderGCPFederationAWSRoleAndRegion(config.Default)
		ts, err := googleutil.AWSFederatedTokenSource(ctx, googleutil.AWSFederationConfig{
			ProjectNumber: destConfig.WorkloadIdentityProjectNumber,
			PoolID:        destConfig.WorkloadIdentityPoolID,
			ProviderID:    destConfig.WorkloadIdentityProviderID,
			WorkspaceID:   destination.WorkspaceID,
			RoleARN:       roleARN,
			Region:        region,
		}, []string{cloudPlatformScope})
		if err != nil {
			return nil, fmt.Errorf("[GoogleCloudFunction] creating workload identity credentials: %w", err)
		}
		impersonationClient = &http.Client{Transport: &oauth2.Transport{Source: ts}}
	}

	return &GoogleCloudFunctionProducer{
		httpClient:          &http.Client{Transport: transport, Timeout: 1 * time.Second},
		client:              client,
		config:              destConfig,
		impersonationClient: impersonationClient,
		tokenRequestTimeout: tokenRequestTimeout,
	}, err
}

func (producer *GoogleCloudFunctionProducer) Produce(jsonData json.RawMessage, _ any) (statusCode int, respStatus, responseMessage string) {
	// Create a POST request
	req, err := http.NewRequest(http.MethodPost, producer.config.FunctionUrl, bytes.NewReader(jsonData))
	if err != nil {
		pkgLogger.Errorn("Failed to create httpRequest for Fn", obskit.Error(err))
		return http.StatusBadRequest, "Failure", fmt.Sprintf("[GoogleCloudFunction] Failed to create httpRequest for Fn: %s", err.Error())
	}

	// Set the appropriate headers
	req.Header.Set("Content-Type", "application/json")
	if producer.config.RequireAuthentication {
		token, err := producer.token()
		if err != nil {
			pkgLogger.Errorn("failed to receive token", obskit.Error(err))
			if producer.config.usesWorkloadIdentity() {
				// Federation spans AWS STS, Google STS and the IAM Credentials API, so a failure is often transient:
				// retry instead of aborting. The error is only logged, since it can carry the Google response body.
				return http.StatusServiceUnavailable, "Failure", "[GoogleCloudFunction] Failed to receive workload identity federation token"
			}
			return http.StatusUnauthorized, "Failure", fmt.Sprintf("[GoogleCloudFunction] Failed to receive token: %s", err.Error())
		}
		req.Header.Set("Authorization", "Bearer "+token.AccessToken)
	}

	// Make the request using the client
	resp, err := producer.httpClient.Do(req)

	var responseBody []byte
	if err == nil {
		defer func() { httputil.CloseResponse(resp) }()
		responseBody, err = io.ReadAll(resp.Body)
	}

	if err != nil {
		if os.IsTimeout(err) {
			return http.StatusAccepted, "Success", "[GoogleCloudFunction] :: Function is called"
		}
		responseMessage = err.Error()
		respStatus = "Failure"
		responseMessage = "[GOOGLE_CLOUD_FUNCTION] error :: Function call was not executed " + responseMessage
		pkgLogger.Errorn("error while calling the function", obskit.Error(err))
		return http.StatusBadRequest, respStatus, responseMessage
	}

	if resp.StatusCode == http.StatusOK {
		respStatus = "Success"
		responseMessage = "[GoogleCloudFunction] :: Function call is executed"
	} else {
		respStatus = "Failure"
		responseMessage = "[GOOGLE_CLOUD_FUNCTION] error :: Function call failed " + string(responseBody)
		pkgLogger.Errorn(responseMessage)
	}
	return resp.StatusCode, respStatus, responseMessage
}

// token returns the cached ID token, minting a new one once it expires. Holding the lock while minting lets
// concurrent Produce calls wait for one token instead of each fetching their own.
func (producer *GoogleCloudFunctionProducer) token() (*oauth2.Token, error) {
	producer.tokenMu.Lock()
	defer producer.tokenMu.Unlock()
	if !producer.config.shouldGenerateToken() {
		return producer.config.Token, nil
	}
	// key token requests go to the token URI from the credentials, so they share the producer's transport
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Transport: producer.httpClient.Transport})
	ctx, cancel := context.WithTimeout(ctx, producer.tokenRequestTimeout.Load())
	defer cancel()
	if err := producer.config.generateToken(ctx, producer.client, producer.impersonationClient); err != nil {
		return nil, err
	}
	return producer.config.Token, nil
}

func (producer *GoogleCloudFunctionProducer) Close() error {
	producer.httpClient.CloseIdleConnections()
	return nil
}
