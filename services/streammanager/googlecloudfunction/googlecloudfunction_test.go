package googlecloudfunction

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/oauth2"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	mock_googlecloudfunction "github.com/rudderlabs/rudder-server/mocks/services/streammanager/googlecloudfunction"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/privateip"
)

var validData = "{\"type\": \"track\", \"event\": \"checkout started\"}"

func TestNewProducer(t *testing.T) {
	destinationConfig := map[string]any{
		"GoogleCloudFunctionUrl": "https://us-location-project-name.cloudfunctions.net/function-x",
		"Credentials":            "crdentials",
		"RequireAuthentication":  false,
	}
	destination := backendconfig.DestinationT{
		Config:      destinationConfig,
		WorkspaceID: "sampleWorkspaceID",
	}
	timeOut := 10 * time.Second
	producer, err := NewProducer(&destination, common.Opts{Timeout: timeOut})
	assert.Nil(t, err)
	assert.NotNil(t, producer)
	assert.NotNil(t, producer.client)
	assert.NotNil(t, producer.httpClient)
	assert.NotNil(t, producer.config)
	assert.Equal(t, destination.Config["GoogleCloudFunctionUrl"], producer.config.FunctionUrl)
	assert.Equal(t, destination.Config["Credentials"], producer.config.Credentials)
	assert.Equal(t, 55*time.Minute, producer.config.TokenTimeout)
}

func TestConfigShouldGenerateToken(t *testing.T) {
	config := &Config{
		RequireAuthentication: true,
		Token:                 &oauth2.Token{},
		TokenCreatedAt:        time.Now(),
		TokenTimeout:          1 * time.Minute,
	}
	assert.False(t, config.shouldGenerateToken())
	config.TokenCreatedAt = time.Now().Add(-2 * time.Minute)
	assert.True(t, config.shouldGenerateToken())
	config.RequireAuthentication = false
	assert.False(t, config.shouldGenerateToken())
}

func TestConfigGenerateToken(t *testing.T) {
	config := &Config{
		RequireAuthentication: true,
		Token:                 &oauth2.Token{},
		TokenCreatedAt:        time.Now(),
		TokenTimeout:          1 * time.Minute,
		Credentials:           `{"type": "service_account", "project_id": "project_id", "private_key_id": "private_key_id", "private_key": "private_key", "client_email": "client_email", "client_id": "client_id", "auth_uri": "auth_uri", "token_uri": "token_uri", "auth_provider_x509_cert_url": "auth_provider_x509_cert_url", "client_x509_cert_url": "client_x509_cert_url", "universe_domain": "universe_domain"}`,
	}
	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	mockClient.EXPECT().
		GetToken(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&oauth2.Token{}, nil)
	err := config.generateToken(context.Background(), mockClient, nil)
	assert.Nil(t, err)
	mockClient.EXPECT().
		GetToken(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, errors.New("token is failed to generate"))
	err = config.generateToken(context.Background(), mockClient, nil)
	assert.NotNil(t, err)
}

func TestNewProduceWithBadServer(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: false,
		FunctionUrl:           "http://rudderstack-non-existing-server:54321",
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	statusCode, responseStatus, responseMessage := producer.Produce([]byte("invalid_json"), map[string]string{})
	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Equal(t, "Failure", responseStatus)
	assert.Contains(t, responseMessage, "Function call was not executed")
}

func TestNewProduceWithInvalidData(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Bad Request", http.StatusBadRequest)
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: false,
		FunctionUrl:           testSrv.URL,
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	statusCode, responseStatus, responseMessage := producer.Produce([]byte("invalid_json"), map[string]string{})
	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Equal(t, "Failure", responseStatus)
	assert.Contains(t, responseMessage, "Bad Request")
}

func TestNewProduceForWithoutAuthenticationAndValidData(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := w.Write([]byte(validData))
		if err != nil {
			panic(err)
		}
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: false,
		FunctionUrl:           testSrv.URL,
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	statusCode, responseStatus, responseMessage := producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, http.StatusOK, statusCode)
	assert.Equal(t, "Success", responseStatus)
	assert.Contains(t, responseMessage, "Function call is executed")
}

func TestNewProduceForWithAuthenticationAndGetTokenFailed(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer someAccessToken" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		}
		_, err := w.Write([]byte("sample respMsg"))
		if err != nil {
			panic(err)
		}
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: true,
		FunctionUrl:           testSrv.URL,
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	mockClient.EXPECT().
		GetToken(gomock.Any(), testSrv.URL, gomock.Any()).
		Return(nil, errors.New("token is failed to generate")).MaxTimes(1)
	statusCode, responseStatus, responseMessage := producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, http.StatusUnauthorized, statusCode)
	assert.Equal(t, "Failure", responseStatus)
	assert.Contains(t, responseMessage, "Failed to receive token")
}

func TestNewProduceForWithAuthenticationAndValidData(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer someAccessToken" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		}
		_, err := w.Write([]byte("sample respMsg"))
		if err != nil {
			panic(err)
		}
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: true,
		FunctionUrl:           testSrv.URL,
		Credentials:           `{"type": "service_account", "project_id": "project_id", "private_key_id": "private_key_id", "private_key": "private_key", "client_email": "client_email", "client_id": "client_id", "auth_uri": "auth_uri", "token_uri": "token_uri", "auth_provider_x509_cert_url": "auth_provider_x509_cert_url", "client_x509_cert_url": "client_x509_cert_url", "universe_domain": "universe_domain"}`,
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	mockClient.EXPECT().
		GetToken(gomock.Any(), testSrv.URL, gomock.Any()).
		Return(&oauth2.Token{AccessToken: "someAccessToken"}, nil).MaxTimes(1)
	statusCode, responseStatus, responseMessage := producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, 200, statusCode)
	assert.Equal(t, "Success", responseStatus)
	assert.Contains(t, responseMessage, "Function call is executed")
}

func TestNewProduceForWithAuthenticationAndTokenTimeout(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer someAccessToken" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		}
		_, err := w.Write([]byte("sample respMsg"))
		if err != nil {
			panic(err)
		}
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: true,
		FunctionUrl:           testSrv.URL,
		TokenTimeout:          1 * time.Millisecond,
		Credentials:           `{"type": "service_account", "project_id": "project_id", "private_key_id": "private_key_id", "private_key": "private_key", "client_email": "client_email", "client_id": "client_id", "auth_uri": "auth_uri", "token_uri": "token_uri", "auth_provider_x509_cert_url": "auth_provider_x509_cert_url", "client_x509_cert_url": "client_x509_cert_url", "universe_domain": "universe_domain"}`,
	}
	producer := &GoogleCloudFunctionProducer{client: mockClient, config: conf, httpClient: http.DefaultClient, tokenRequestTimeout: config.SingleValueLoader(10 * time.Second)}
	// Token will expire in 1 ms so it will call GetToken twice
	mockClient.EXPECT().
		GetToken(gomock.Any(), testSrv.URL, gomock.Any()).
		Return(&oauth2.Token{AccessToken: "someAccessToken"}, nil).Times(2)
	statusCode, responseStatus, responseMessage := producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, 200, statusCode)
	assert.Equal(t, "Success", responseStatus)
	assert.Contains(t, responseMessage, "Function call is executed")
	time.Sleep(1 * time.Millisecond)
	statusCode, responseStatus, responseMessage = producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, 200, statusCode)
	assert.Equal(t, "Success", responseStatus)
	assert.Contains(t, responseMessage, "Function call is executed")
}

func TestNewProduceWhenRequestTimedout(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		if r.Header.Get("Authorization") != "Bearer someAccessToken" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		}
		_, err := w.Write([]byte("sample respMsg"))
		if err != nil {
			panic(err)
		}
	}))

	ctrl := gomock.NewController(t)
	mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(ctrl)
	conf := &Config{
		RequireAuthentication: true,
		FunctionUrl:           testSrv.URL,
		Credentials:           `{"type": "service_account", "project_id": "project_id", "private_key_id": "private_key_id", "private_key": "private_key", "client_email": "client_email", "client_id": "client_id", "auth_uri": "auth_uri", "token_uri": "token_uri", "auth_provider_x509_cert_url": "auth_provider_x509_cert_url", "client_x509_cert_url": "client_x509_cert_url", "universe_domain": "universe_domain"}`,
	}
	producer := &GoogleCloudFunctionProducer{
		client:     mockClient,
		config:     conf,
		httpClient: &http.Client{Timeout: 1 * time.Millisecond},

		tokenRequestTimeout: config.SingleValueLoader(10 * time.Second),
	}
	mockClient.EXPECT().
		GetToken(gomock.Any(), testSrv.URL, gomock.Any()).
		Return(&oauth2.Token{AccessToken: "someAccessToken"}, nil).MaxTimes(1)
	statusCode, responseStatus, responseMessage := producer.Produce(
		[]byte(validData),
		map[string]string{})
	assert.Equal(t, http.StatusAccepted, statusCode)
	assert.Equal(t, "Success", responseStatus)
	assert.Contains(t, responseMessage, "Function is called")
}

func TestProduceBlocksPrivateIPs(t *testing.T) {
	testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validData))
	}))
	defer testSrv.Close()

	newProducer := func(t *testing.T, blockPrivateIPs bool) *GoogleCloudFunctionProducer {
		config.Set("Router.GOOGLE_CLOUD_FUNCTION.blockPrivateIPs", blockPrivateIPs)
		t.Cleanup(config.Reset)
		producer, err := NewProducer(&backendconfig.DestinationT{
			Config:                map[string]any{"googleCloudFunctionUrl": testSrv.URL},
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "GOOGLE_CLOUD_FUNCTION"},
		}, common.Opts{})
		require.NoError(t, err)
		return producer
	}

	t.Run("blocked", func(t *testing.T) {
		statusCode, responseStatus, responseMessage := newProducer(t, true).Produce([]byte(validData), nil)
		require.Equal(t, http.StatusBadRequest, statusCode)
		require.Equal(t, "Failure", responseStatus)
		require.Contains(t, responseMessage, privateip.ErrDenied.Error())
	})

	t.Run("allowed", func(t *testing.T) {
		statusCode, responseStatus, _ := newProducer(t, false).Produce([]byte(validData), nil)
		require.Equal(t, http.StatusOK, statusCode)
		require.Equal(t, "Success", responseStatus)
	})
}

func wifDestinationConfig() map[string]any {
	return map[string]any{
		"googleCloudFunctionUrl":               "https://us-central1-project.cloudfunctions.net/function-x",
		"requireAuthentication":                true,
		"authMethod":                           "workloadIdentityFederation",
		"workloadIdentityProjectNumber":        "123456789012",
		"workloadIdentityPoolId":               "rudderstack-pool",
		"workloadIdentityProviderId":           "rudderstack-aws",
		"workloadIdentityTargetServiceAccount": "invoker@project.iam.gserviceaccount.com",
	}
}

func TestNewProducerWorkloadIdentity(t *testing.T) {
	newProducer := func(destConfig map[string]any) (*GoogleCloudFunctionProducer, error) {
		return NewProducer(&backendconfig.DestinationT{Config: destConfig, WorkspaceID: "sampleWorkspaceID"}, common.Opts{})
	}

	t.Run("valid config is accepted", func(t *testing.T) {
		_, err := newProducer(wifDestinationConfig())
		require.NoError(t, err)
	})

	t.Run("target service account is required", func(t *testing.T) {
		destConfig := wifDestinationConfig()
		delete(destConfig, "workloadIdentityTargetServiceAccount")
		_, err := newProducer(destConfig)
		require.ErrorContains(t, err, "target service account is required")
	})

	t.Run("pool fields are required", func(t *testing.T) {
		destConfig := wifDestinationConfig()
		delete(destConfig, "workloadIdentityPoolId")
		_, err := newProducer(destConfig)
		require.ErrorContains(t, err, "pool id is required")
	})

	t.Run("ignored when authentication is not required", func(t *testing.T) {
		destConfig := wifDestinationConfig()
		destConfig["requireAuthentication"] = false
		delete(destConfig, "workloadIdentityTargetServiceAccount")
		_, err := newProducer(destConfig)
		require.NoError(t, err)
	})
}

func TestProduceWithWorkloadIdentity(t *testing.T) {
	newProducer := func(t *testing.T, functionURL string) (*GoogleCloudFunctionProducer, *mock_googlecloudfunction.MockGoogleCloudFunctionClient) {
		mockClient := mock_googlecloudfunction.NewMockGoogleCloudFunctionClient(gomock.NewController(t))
		conf := &Config{
			RequireAuthentication:                true,
			FunctionUrl:                          functionURL,
			TokenTimeout:                         time.Minute,
			AuthMethod:                           "workloadIdentityFederation",
			WorkloadIdentityTargetServiceAccount: "invoker@project.iam.gserviceaccount.com",
		}
		return &GoogleCloudFunctionProducer{
			client:              mockClient,
			config:              conf,
			httpClient:          http.DefaultClient,
			impersonationClient: http.DefaultClient,
			tokenRequestTimeout: config.SingleValueLoader(10 * time.Second),
		}, mockClient
	}

	t.Run("sends the impersonated ID token", func(t *testing.T) {
		testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer impersonatedIDToken" {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(validData))
		}))
		defer testSrv.Close()

		producer, mockClient := newProducer(t, testSrv.URL)
		mockClient.EXPECT().GetToken(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		mockClient.EXPECT().
			GetImpersonatedToken(gomock.Any(), testSrv.URL, "invoker@project.iam.gserviceaccount.com", gomock.Any()).
			Return(&oauth2.Token{AccessToken: "impersonatedIDToken"}, nil).Times(1)

		// the second call reuses the cached token
		for range 2 {
			statusCode, responseStatus, _ := producer.Produce([]byte(validData), nil)
			require.Equal(t, http.StatusOK, statusCode)
			require.Equal(t, "Success", responseStatus)
		}
	})

	t.Run("concurrent calls share one token", func(t *testing.T) {
		testSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		defer testSrv.Close()

		producer, mockClient := newProducer(t, testSrv.URL)
		mockClient.EXPECT().
			GetImpersonatedToken(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&oauth2.Token{AccessToken: "impersonatedIDToken"}, nil).Times(1)

		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				statusCode, _, _ := producer.Produce([]byte(validData), nil)
				assert.Equal(t, http.StatusOK, statusCode)
			})
		}
		wg.Wait()
	})

	t.Run("token request is bounded by the timeout", func(t *testing.T) {
		producer, mockClient := newProducer(t, "http://rudderstack-non-existing-server:54321")
		producer.tokenRequestTimeout = config.SingleValueLoader(10 * time.Millisecond)
		mockClient.EXPECT().
			GetImpersonatedToken(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _, _ string, _ ...option.ClientOption) (*oauth2.Token, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}).Times(1)

		statusCode, _, _ := producer.Produce([]byte(validData), nil)
		require.Equal(t, http.StatusServiceUnavailable, statusCode)
	})

	t.Run("token failure is retryable and does not expose the error", func(t *testing.T) {
		producer, mockClient := newProducer(t, "http://rudderstack-non-existing-server:54321")
		mockClient.EXPECT().
			GetImpersonatedToken(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, errors.New(`impersonate: status code 403: {"error": "permission denied"}`)).Times(1)

		statusCode, responseStatus, responseMessage := producer.Produce([]byte(validData), nil)
		require.Equal(t, http.StatusServiceUnavailable, statusCode)
		require.Equal(t, "Failure", responseStatus)
		require.Equal(t, "[GoogleCloudFunction] Failed to receive workload identity federation token", responseMessage)
	})
}
