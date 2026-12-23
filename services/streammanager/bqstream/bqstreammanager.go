//go:generate mockgen -destination=../../../mocks/services/streammanager/bqstream/mock_bqstream.go -package mock_bqstream github.com/rudderlabs/rudder-server/services/streammanager/bqstream BQClient

package bqstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/bigquery"
	"github.com/tidwall/gjson"
	gbq "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

type Config struct {
	Credentials string `json:"credentials"`
	ProjectId   string `json:"projectId"`
	DatasetId   string `json:"datasetId"`
	TableId     string `json:"tableId"`
}

// https://stackoverflow.com/questions/55951812/insert-into-bigquery-without-a-well-defined-struct
type GenericRecord map[string]bigquery.Value

type BQClient interface {
	Put(ctx context.Context, datasetID, tableID string, records []*GenericRecord) error
	Close() error
}

type BQStreamProducer struct {
	Opts   common.Opts
	Client BQClient
}

type Client struct {
	bqClient *bigquery.Client
}

func (c *Client) Put(ctx context.Context, datasetID, tableID string, records []*GenericRecord) error {
	bqInserter := c.bqClient.Dataset(datasetID).Table(tableID).Inserter()
	return bqInserter.Put(ctx, records)
}

func (c *Client) Close() error {
	return c.bqClient.Close()
}

func (rec GenericRecord) Save() (map[string]bigquery.Value, string, error) {
	var insertID string
	if columnVal, isInsertIdPresent := rec["insertId"]; isInsertIdPresent {
		insertID = columnVal.(string)
		delete(rec, "insertId")
	}
	return rec, insertID, nil
}

var pkgLogger logger.Logger

func Init() {
	pkgLogger = logger.NewLogger().Child("streammanager").Child("bqstream")
}

func init() {
	Init()
}

func NewProducer(destination *backendconfig.DestinationT, o common.Opts) (*BQStreamProducer, error) {
	return newProducer(config.Default, stats.Default, destination, o)
}

func newProducer(conf *config.Config, stat stats.Stats, destination *backendconfig.DestinationT, o common.Opts) (*BQStreamProducer, error) {
	var destConf Config
	jsonConfig, err := jsonrs.Marshal(destination.Config)
	if err != nil {
		return nil, fmt.Errorf("[BQStream] Error while marshalling destination config :: %w", err)
	}
	err = jsonrs.Unmarshal(jsonConfig, &destConf)
	if err != nil {
		return nil, createErr(err, "error in BQStream while unmarshalling destination config")
	}
	ctx := context.Background()
	destType := destination.DestinationDefinition.Name
	scopes := []string{gbq.BigqueryInsertdataScope}
	opts := []option.ClientOption{option.WithScopes(scopes...)}
	if !googleutil.ShouldSkipCredentialsInit(destConf.Credentials) {
		confCreds := []byte(destConf.Credentials)
		if err = testconfig.CheckServiceAccountKey(conf, stat, testconfig.DestOf(destination), confCreds); err != nil {
			return nil, createErr(err, "incompatible credentials")
		}
		creds, err := newCredentials(conf, confCreds, destType, scopes)
		if err != nil {
			return nil, createErr(err, "error while creating credentials")
		}
		opts = append(opts, option.WithAuthCredentials(creds))
	}
	// Always supply our own HTTP client so the connection pool is tuned to the
	// number of router workers (see baseTransport). When enabled, it also gzip-
	// compresses the streaming insert request bodies over the wire; the BigQuery
	// insertAll endpoint accepts gzipped bodies via Content-Encoding: gzip
	// (see https://github.com/googleapis/google-cloud-go/issues/1919).
	compress := conf.GetBoolVar(false, "Router.BQSTREAM.enableCompression")
	dialer := privateip.NewDialer(conf, destType)
	httpClient, err := newHTTPClient(ctx, dialer, compress, opts...)
	if err != nil {
		return nil, createErr(err, "error while creating http client")
	}
	opts = append(opts, option.WithHTTPClient(httpClient))
	bqClient, err := bigquery.NewClient(ctx, destConf.ProjectId, opts...)
	if err != nil {
		return nil, err
	}
	return &BQStreamProducer{Client: &Client{bqClient: bqClient}, Opts: o}, nil
}

// newCredentials builds service account credentials whose token requests dial through the private IP guard.
// Tokens are fetched from the key's token_uri, which comes from the destination config like any other
// destination URL.
func newCredentials(conf *config.Config, confCreds []byte, destType string, scopes []string) (*auth.Credentials, error) {
	tokenTransport, err := privateip.NewTransport(conf, destType)
	if err != nil {
		return nil, err
	}
	return credentials.NewCredentialsFromJSON(credentials.ServiceAccount, confCreds, &credentials.DetectOptions{
		Scopes: scopes,
		// Same timeout as the auth library's default token client.
		Client: &http.Client{Transport: tokenTransport, Timeout: 30 * time.Second},
	})
}

func (producer *BQStreamProducer) Produce(jsonData json.RawMessage, _ any) (statusCode int, respStatus, responseMessage string) {
	client := producer.Client
	if client == nil {
		return http.StatusBadRequest, "Failure", "[BQStream] error :: invalid client"
	}
	parsedJSON := gjson.ParseBytes(jsonData)
	dsId := parsedJSON.Get("datasetId").String()
	tblId := parsedJSON.Get("tableId").String()
	props := parsedJSON.Get("properties")

	var genericRecs []*GenericRecord
	if props.IsArray() {
		err := jsonrs.Unmarshal([]byte(props.String()), &genericRecs)
		if err != nil {
			return http.StatusBadRequest, "Failure", createErr(err, "error in unmarshalling data").Error()
		}
	} else {
		var genericRec *GenericRecord
		err := jsonrs.Unmarshal([]byte(props.String()), &genericRec)
		if err != nil {
			return http.StatusBadRequest, "Failure", createErr(err, "error in unmarshalling data").Error()
		}
		genericRecs = append(genericRecs, genericRec)
	}

	ctx, cancel := context.WithTimeout(context.Background(), producer.Opts.Timeout)
	defer cancel()
	err := client.Put(ctx, dsId, tblId, genericRecs)
	if err != nil {
		statusCode, responseMessage = handleInsertError(err)
		return statusCode, "Failure", responseMessage
	}

	return http.StatusOK, "Success", `[BQStream] Successful insertion of data`
}

func handleInsertError(err error) (statusCode int, responseMessage string) {
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout, createErr(err, "timeout in data insertion").Error()
	}
	if errors.Is(err, privateip.ErrDenied) {
		return http.StatusForbidden, createErr(err, "error in data insertion").Error()
	}
	if _, ok := errors.AsType[bigquery.PutMultiError](err); ok {
		return http.StatusBadRequest, createErr(err, "error in data insertion").Error()
	}
	if serviceErr, ok := errors.AsType[*googleapi.Error](err); ok {
		return serviceErr.Code, createErr(err, "error in data insertion").Error()
	}
	return http.StatusInternalServerError, createErr(err, "error in data insertion").Error()
}

func (producer *BQStreamProducer) Close() error {
	client := producer.Client
	if client == nil {
		return createErr(nil, "error while trying to close the client")
	}

	err := client.Close()
	if err != nil {
		return createErr(err, "error while closing the client")
	}
	return err
}

func createErr(err error, msg string) error {
	fmtMsg := fmt.Errorf("[BQStream] error :: %v:: %w", msg, err).Error()
	pkgLogger.Errorn("[BQStream] error", logger.NewStringField("message", msg), obskit.Error(err))
	return errors.New(fmtMsg)
}
