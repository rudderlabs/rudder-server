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
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/idtoken"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/httputil"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

type Config struct {
	Credentials           string        `json:"credentials"`
	RequireAuthentication bool          `json:"requireAuthentication"`
	FunctionUrl           string        `json:"googleCloudFunctionUrl"`
	Token                 *oauth2.Token `json:"token"`
	TokenCreatedAt        time.Time     `json:"tokenCreatedAt"`
	TokenTimeout          time.Duration `json:"tokenTimeout"`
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

func (config *Config) generateToken(ctx context.Context, client GoogleCloudFunctionClient) error {
	// The key was checked when the producer was created, see NewProducer.
	token, err := client.GetToken(ctx, config.FunctionUrl, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(config.Credentials)))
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
}

type GoogleCloudFunctionClient interface {
	GetToken(ctx context.Context, functionUrl string, opts ...option.ClientOption) (*oauth2.Token, error)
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

func getFunctionConfig(fnConfig Config) *Config {
	fnConfig.TokenTimeout = config.GetDurationVar(55, time.Minute, "google.cloudfunction.token.timeout")
	return &fnConfig
}

// NewProducer creates a producer based on destination config
func NewProducer(destination *backendconfig.DestinationT, o common.Opts) (*GoogleCloudFunctionProducer, error) {
	return newProducer(config.Default, stats.Default, destination, o)
}

func newProducer(conf *config.Config, stat stats.Stats, destination *backendconfig.DestinationT, _ common.Opts) (*GoogleCloudFunctionProducer, error) {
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
	if destConfig.RequireAuthentication {
		if err := testconfig.CheckServiceAccountKey(conf, stat, testconfig.DestOf(destination), []byte(destConfig.Credentials)); err != nil {
			return nil, fmt.Errorf("[GoogleCloudFunction] incompatible credentials: %w", err)
		}
	}

	transport, err := privateip.NewTransport(conf, destination.DestinationDefinition.Name)
	if err != nil {
		return nil, fmt.Errorf("[GoogleCloudFunction] creating transport: %w", err)
	}

	return &GoogleCloudFunctionProducer{
		httpClient: &http.Client{Transport: transport, Timeout: 1 * time.Second},
		client:     client,
		config:     destConfig,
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
	if producer.config.shouldGenerateToken() {
		// Token requests go to the token URI from the credentials, so they share the producer's transport.
		ctx := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Transport: producer.httpClient.Transport})
		err := producer.config.generateToken(ctx, producer.client)
		if err != nil {
			pkgLogger.Errorn("failed to receive token", obskit.Error(err))
			return http.StatusUnauthorized, "Failure", fmt.Sprintf("[GoogleCloudFunction] Failed to receive token: %s", err.Error())
		}
	}
	if producer.config.RequireAuthentication && producer.config.Token != nil {
		req.Header.Set("Authorization", "Bearer "+producer.config.Token.AccessToken)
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

func (producer *GoogleCloudFunctionProducer) Close() error {
	producer.httpClient.CloseIdleConnections()
	return nil
}
