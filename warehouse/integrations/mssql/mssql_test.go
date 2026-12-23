package mssql_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	kithelper "github.com/rudderlabs/rudder-go-kit/testhelper"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/compose"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/compose/testcompose"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/client"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/mssql"
	whth "github.com/rudderlabs/rudder-server/warehouse/integrations/testhelper"
	mockuploader "github.com/rudderlabs/rudder-server/warehouse/internal/mocks/utils"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

func TestIntegration(t *testing.T) {
	if os.Getenv("SLOW") != "1" {
		t.Skip("Skipping tests. Add 'SLOW=1' env var to run test.")
	}

	misc.Init()
	validations.Init()
	whutils.Init()

	destType := whutils.MSSQL

	host := "localhost"
	database := "master"
	user := "SA"
	password := "reallyStrongPwd123"
	bucketName := "testbucket"
	accessKeyID := "MYACCESSKEY"
	secretAccessKey := "MYSECRETKEY"
	region := "us-east-1"

	t.Run("Events flow", func(t *testing.T) {
		httpPort, err := kithelper.GetFreePort()
		require.NoError(t, err)

		c := testcompose.New(t, compose.FilePaths([]string{"testdata/docker-compose.yml", "../testdata/docker-compose.jobsdb.yml", "../testdata/docker-compose.minio.yml", "../testdata/docker-compose.transformer.yml"}))
		c.Start(context.Background())

		workspaceID := whutils.RandHex()
		jobsDBPort := c.Port("jobsDb", 5432)
		mssqlPort := c.Port("mssql", 1433)
		minioEndpoint := fmt.Sprintf("localhost:%d", c.Port("minio", 9000))
		transformerURL := fmt.Sprintf("http://localhost:%d", c.Port("transformer", 9090))

		jobsDB := whth.JobsDB(t, jobsDBPort)

		expectedUploadJobSchema := model.Schema{
			"screens":       {"context_source_id": "nvarchar", "user_id": "nvarchar", "sent_at": "datetimeoffset", "context_request_ip": "nvarchar", "original_timestamp": "datetimeoffset", "url": "nvarchar", "context_source_type": "nvarchar", "_between": "nvarchar", "timestamp": "datetimeoffset", "context_ip": "nvarchar", "context_destination_type": "nvarchar", "received_at": "datetimeoffset", "title": "nvarchar", "uuid_ts": "datetimeoffset", "context_destination_id": "nvarchar", "name": "nvarchar", "id": "nvarchar", "_as": "nvarchar"},
			"identifies":    {"context_ip": "nvarchar", "context_destination_id": "nvarchar", "email": "nvarchar", "context_request_ip": "nvarchar", "sent_at": "datetimeoffset", "uuid_ts": "datetimeoffset", "_as": "nvarchar", "logins": "bigint", "context_source_type": "nvarchar", "context_traits_logins": "bigint", "name": "nvarchar", "context_destination_type": "nvarchar", "_between": "nvarchar", "id": "nvarchar", "timestamp": "datetimeoffset", "received_at": "datetimeoffset", "user_id": "nvarchar", "context_traits_email": "nvarchar", "context_traits_as": "nvarchar", "context_traits_name": "nvarchar", "original_timestamp": "datetimeoffset", "context_traits_between": "nvarchar", "context_source_id": "nvarchar"},
			"users":         {"context_traits_name": "nvarchar", "context_traits_between": "nvarchar", "context_request_ip": "nvarchar", "context_traits_logins": "bigint", "context_destination_id": "nvarchar", "email": "nvarchar", "logins": "bigint", "_as": "nvarchar", "context_source_id": "nvarchar", "uuid_ts": "datetimeoffset", "context_source_type": "nvarchar", "context_traits_email": "nvarchar", "name": "nvarchar", "id": "nvarchar", "_between": "nvarchar", "context_ip": "nvarchar", "received_at": "datetimeoffset", "sent_at": "datetimeoffset", "context_traits_as": "nvarchar", "context_destination_type": "nvarchar", "timestamp": "datetimeoffset", "original_timestamp": "datetimeoffset"},
			"product_track": {"review_id": "nvarchar", "context_source_id": "nvarchar", "user_id": "nvarchar", "timestamp": "datetimeoffset", "uuid_ts": "datetimeoffset", "review_body": "nvarchar", "context_source_type": "nvarchar", "_as": "nvarchar", "_between": "nvarchar", "id": "nvarchar", "rating": "bigint", "event": "nvarchar", "original_timestamp": "datetimeoffset", "context_destination_type": "nvarchar", "context_ip": "nvarchar", "context_destination_id": "nvarchar", "sent_at": "datetimeoffset", "received_at": "datetimeoffset", "event_text": "nvarchar", "product_id": "nvarchar", "context_request_ip": "nvarchar"},
			"tracks":        {"original_timestamp": "datetimeoffset", "context_destination_id": "nvarchar", "event": "nvarchar", "context_request_ip": "nvarchar", "uuid_ts": "datetimeoffset", "context_destination_type": "nvarchar", "user_id": "nvarchar", "sent_at": "datetimeoffset", "context_source_type": "nvarchar", "context_ip": "nvarchar", "timestamp": "datetimeoffset", "received_at": "datetimeoffset", "context_source_id": "nvarchar", "event_text": "nvarchar", "id": "nvarchar"},
			"aliases":       {"context_request_ip": "nvarchar", "context_destination_type": "nvarchar", "context_destination_id": "nvarchar", "previous_id": "nvarchar", "context_ip": "nvarchar", "sent_at": "datetimeoffset", "id": "nvarchar", "uuid_ts": "datetimeoffset", "timestamp": "datetimeoffset", "original_timestamp": "datetimeoffset", "context_source_id": "nvarchar", "user_id": "nvarchar", "context_source_type": "nvarchar", "received_at": "datetimeoffset"},
			"pages":         {"name": "nvarchar", "url": "nvarchar", "id": "nvarchar", "timestamp": "datetimeoffset", "title": "nvarchar", "user_id": "nvarchar", "context_source_id": "nvarchar", "context_source_type": "nvarchar", "original_timestamp": "datetimeoffset", "context_request_ip": "nvarchar", "received_at": "datetimeoffset", "_between": "nvarchar", "context_destination_type": "nvarchar", "uuid_ts": "datetimeoffset", "context_destination_id": "nvarchar", "sent_at": "datetimeoffset", "context_ip": "nvarchar", "_as": "nvarchar"},
			"groups":        {"_as": "nvarchar", "user_id": "nvarchar", "context_destination_type": "nvarchar", "sent_at": "datetimeoffset", "context_source_type": "nvarchar", "received_at": "datetimeoffset", "context_ip": "nvarchar", "industry": "nvarchar", "timestamp": "datetimeoffset", "group_id": "nvarchar", "uuid_ts": "datetimeoffset", "context_source_id": "nvarchar", "context_request_ip": "nvarchar", "_between": "nvarchar", "original_timestamp": "datetimeoffset", "name": "nvarchar", "_plan": "nvarchar", "context_destination_id": "nvarchar", "employees": "bigint", "id": "nvarchar"},
		}
		expectedSourceJobSchema := model.Schema{
			"tracks":       {"original_timestamp": "datetimeoffset", "sent_at": "datetimeoffset", "timestamp": "datetimeoffset", "context_source_id": "nvarchar", "context_ip": "nvarchar", "context_destination_type": "nvarchar", "uuid_ts": "datetimeoffset", "event_text": "nvarchar", "context_request_ip": "nvarchar", "context_sources_job_id": "nvarchar", "context_sources_version": "nvarchar", "context_sources_task_run_id": "nvarchar", "id": "nvarchar", "channel": "nvarchar", "received_at": "datetimeoffset", "context_destination_id": "nvarchar", "context_source_type": "nvarchar", "user_id": "nvarchar", "context_sources_job_run_id": "nvarchar", "event": "nvarchar"},
			"google_sheet": {"_as": "nvarchar", "review_body": "nvarchar", "rating": "bigint", "context_source_type": "nvarchar", "_between": "nvarchar", "context_destination_id": "nvarchar", "review_id": "nvarchar", "context_sources_version": "nvarchar", "context_destination_type": "nvarchar", "id": "nvarchar", "user_id": "nvarchar", "context_request_ip": "nvarchar", "original_timestamp": "datetimeoffset", "received_at": "datetimeoffset", "product_id": "nvarchar", "context_sources_task_run_id": "nvarchar", "event": "nvarchar", "context_source_id": "nvarchar", "sent_at": "datetimeoffset", "uuid_ts": "datetimeoffset", "timestamp": "datetimeoffset", "context_sources_job_run_id": "nvarchar", "context_ip": "nvarchar", "context_sources_job_id": "nvarchar", "channel": "nvarchar", "event_text": "nvarchar"},
		}
		userIDFormat := "userId_mssql"
		userIDSQL := "LEFT(user_id, CHARINDEX('_', user_id, CHARINDEX('_', user_id) + 1) - 1)"
		uuidTSSQL := "LEFT(uuid_ts, 10)"

		testcase := []struct {
			name                  string
			tables                []string
			sourceJob             bool
			jobRunID1, taskRunID1 string
			jobRunID2, taskRunID2 string
			eventFilePrefix       string
			verifySchema          func(t *testing.T, db *sql.DB, namespace string)
			verifyRecords         func(t *testing.T, db *sql.DB, sourceID, destinationID, namespace, jobRunID, taskRunID string)
		}{
			{
				name:            "Upload Job",
				tables:          []string{"identifies", "users", "tracks", "product_track", "pages", "screens", "aliases", "groups"},
				eventFilePrefix: "../testdata/upload-job",
				verifySchema: func(t *testing.T, db *sql.DB, namespace string) {
					t.Helper()
					schema := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT table_name, column_name, data_type FROM INFORMATION_SCHEMA.COLUMNS WHERE table_schema = '%s';`, namespace))
					require.Equal(t, expectedUploadJobSchema, whth.ConvertRecordsToSchema(schema))
				},
				verifyRecords: func(t *testing.T, db *sql.DB, sourceID, destinationID, namespace, jobRunID, taskRunID string) {
					t.Helper()
					identifiesRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT %s, %s, context_traits_logins, _as, name, logins, email, original_timestamp, context_ip, context_traits_as, timestamp, received_at, context_destination_type, sent_at, context_source_type, context_traits_between, context_source_id, context_traits_name, context_request_ip, _between, context_traits_email, context_destination_id, id FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "identifies"))
					require.ElementsMatch(t, identifiesRecords, whth.UploadJobIdentifiesRecords(userIDFormat, sourceID, destinationID, destType))
					usersRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT context_source_id, context_destination_type, context_request_ip, context_traits_name, context_traits_between, _as, logins, sent_at, context_traits_logins, context_ip, _between, context_traits_email, timestamp, context_destination_id, email, context_traits_as, context_source_type, LEFT(id, CHARINDEX('_', id, CHARINDEX('_', id) + 1) - 1), %s, received_at, name, original_timestamp FROM %q.%q ORDER BY id;`, uuidTSSQL, namespace, "users"))
					require.ElementsMatch(t, usersRecords, whth.UploadJobUsersRecords(userIDFormat, sourceID, destinationID, destType))
					tracksRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT original_timestamp, context_destination_id, context_destination_type, %s, context_source_type, timestamp, id, event, sent_at, context_ip, event_text, context_source_id, context_request_ip, received_at, %s FROM %q.%q ORDER BY id;`, uuidTSSQL, userIDSQL, namespace, "tracks"))
					require.ElementsMatch(t, tracksRecords, whth.UploadJobTracksRecords(userIDFormat, sourceID, destinationID, destType))
					productTrackRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT timestamp, %s, product_id, received_at, context_source_id, sent_at, context_source_type, context_ip, context_destination_type, original_timestamp, context_request_ip, context_destination_id, %s, _as, review_body, _between, review_id, event_text, id, event, rating FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "product_track"))
					require.ElementsMatch(t, productTrackRecords, whth.UploadJobProductTrackRecords(userIDFormat, sourceID, destinationID, destType))
					pagesRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT %s, context_source_id, id, title, timestamp, context_source_type, _as, received_at, context_destination_id, context_ip, context_destination_type, name, original_timestamp, _between, context_request_ip, sent_at, url, %s FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "pages"))
					require.ElementsMatch(t, pagesRecords, whth.UploadJobPagesRecords(userIDFormat, sourceID, destinationID, destType))
					screensRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT context_destination_type, url, context_source_type, title, original_timestamp, %s, _between, context_ip, name, context_request_ip, %s, context_source_id, id, received_at, context_destination_id, timestamp, sent_at, _as FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "screens"))
					require.ElementsMatch(t, screensRecords, whth.UploadJobScreensRecords(userIDFormat, sourceID, destinationID, destType))
					aliasesRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT context_source_id, context_destination_id, context_ip, sent_at, id, %s, %s, previous_id, original_timestamp, context_source_type, received_at, context_destination_type, context_request_ip, timestamp FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "aliases"))
					require.ElementsMatch(t, aliasesRecords, whth.UploadJobAliasesRecords(userIDFormat, sourceID, destinationID, destType))
					groupsRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT context_destination_type, id, _between, _plan, original_timestamp, %s, context_source_id, sent_at, %s, group_id, industry, context_request_ip, context_source_type, timestamp, employees, _as, context_destination_id, received_at, name, context_ip FROM %q.%q ORDER BY id;`, uuidTSSQL, userIDSQL, namespace, "groups"))
					require.ElementsMatch(t, groupsRecords, whth.UploadJobGroupsRecords(userIDFormat, sourceID, destinationID, destType))
				},
			},
			{
				name:            "Source Job",
				tables:          []string{"tracks", "google_sheet"},
				sourceJob:       true,
				jobRunID1:       misc.FastUUID().String(),
				taskRunID1:      misc.FastUUID().String(),
				jobRunID2:       misc.FastUUID().String(),
				taskRunID2:      misc.FastUUID().String(),
				eventFilePrefix: "../testdata/source-job",
				verifySchema: func(t *testing.T, db *sql.DB, namespace string) {
					t.Helper()
					schema := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT table_name, column_name, data_type FROM INFORMATION_SCHEMA.COLUMNS WHERE table_schema = '%s';`, namespace))
					require.Equal(t, expectedSourceJobSchema, whth.ConvertRecordsToSchema(schema))
				},
				verifyRecords: func(t *testing.T, db *sql.DB, sourceID, destinationID, namespace, jobRunID, taskRunID string) {
					t.Helper()
					tracksRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT channel, context_sources_job_id, received_at, context_sources_version, %s, sent_at, context_ip, event, event_text, %s, context_destination_id, id, context_request_ip, context_source_type, original_timestamp, context_sources_job_run_id, context_sources_task_run_id, context_source_id, context_destination_type, timestamp FROM %q.%q ORDER BY id;`, uuidTSSQL, userIDSQL, namespace, "tracks"))
					require.ElementsMatch(t, tracksRecords, whth.SourceJobTracksRecords(userIDFormat, sourceID, destinationID, destType, jobRunID, taskRunID))
					googleSheetRecords := whth.RetrieveRecordsFromWarehouse(t, db, fmt.Sprintf(`SELECT product_id, sent_at, _between, context_request_ip, context_sources_job_run_id, channel, review_body, context_source_id, original_timestamp, context_destination_id, context_sources_job_id, event, context_sources_task_run_id, context_source_type, %s, context_ip, timestamp, id, received_at, review_id, %s, context_sources_version, context_destination_type, event_text, _as, rating FROM %q.%q ORDER BY id;`, userIDSQL, uuidTSSQL, namespace, "google_sheet"))
					require.ElementsMatch(t, googleSheetRecords, whth.SourceJobGoogleSheetRecords(userIDFormat, sourceID, destinationID, destType, jobRunID, taskRunID))
				},
			},
		}

		for _, tc := range testcase {
			t.Run(tc.name, func(t *testing.T) {
				var (
					sourceID      = whutils.RandHex()
					destinationID = whutils.RandHex()
					writeKey      = whutils.RandHex()
					namespace     = whth.RandSchema(destType)
				)

				destination := backendconfigtest.NewDestinationBuilder(destType).
					WithID(destinationID).
					WithRevisionID(destinationID).
					WithConfigOption("host", host).
					WithConfigOption("database", database).
					WithConfigOption("user", user).
					WithConfigOption("password", password).
					WithConfigOption("port", strconv.Itoa(mssqlPort)).
					WithConfigOption("sslMode", "disable").
					WithConfigOption("namespace", namespace).
					WithConfigOption("bucketProvider", whutils.MINIO).
					WithConfigOption("bucketName", bucketName).
					WithConfigOption("accessKeyID", accessKeyID).
					WithConfigOption("secretAccessKey", secretAccessKey).
					WithConfigOption("useSSL", false).
					WithConfigOption("endPoint", minioEndpoint).
					WithConfigOption("useRudderStorage", false).
					WithConfigOption("syncFrequency", "30").
					WithConfigOption("allowUsersContextTraits", true).
					WithConfigOption("underscoreDivideNumbers", true).
					WithConfigOption("cleanupObjectStorageFiles", true).
					Build()

				workspaceConfig := backendconfigtest.NewConfigBuilder().
					WithSource(
						backendconfigtest.NewSourceBuilder().
							WithID(sourceID).
							WithWriteKey(writeKey).
							WithWorkspaceID(workspaceID).
							WithConnection(destination).
							Build(),
					).
					WithWorkspaceID(workspaceID).
					Build()

				t.Setenv("RSERVER_WAREHOUSE_MSSQL_SLOW_QUERY_THRESHOLD", "0s")
				t.Setenv("RSERVER_WAREHOUSE_MSSQL_MAX_PARALLEL_LOADS", "8")
				t.Setenv("RSERVER_WAREHOUSE_MSSQL_ENABLE_DELETE_BY_JOBS", "true")

				whth.BootstrapSvc(t, workspaceConfig, httpPort, jobsDBPort)

				db := pingMSSQL(t, context.Background(), fmt.Sprintf("sqlserver://%s:%s@%s:%d?TrustServerCertificate=true&database=%s&encrypt=disable",
					user, password, host, mssqlPort, database,
				))

				sqlClient := &client.Client{
					SQL:  db,
					Type: client.SQLClient,
				}

				conf := map[string]any{
					"bucketProvider":   whutils.MINIO,
					"bucketName":       bucketName,
					"accessKeyID":      accessKeyID,
					"secretAccessKey":  secretAccessKey,
					"useSSL":           false,
					"endPoint":         minioEndpoint,
					"useRudderStorage": false,
				}

				t.Log("verifying test case 1")
				ts1 := whth.TestConfig{
					WriteKey:        writeKey,
					Schema:          namespace,
					Tables:          tc.tables,
					SourceID:        sourceID,
					DestinationID:   destinationID,
					Config:          conf,
					WorkspaceID:     workspaceID,
					DestinationType: destType,
					JobsDB:          jobsDB,
					HTTPPort:        httpPort,
					Client:          sqlClient,
					SourceJob:       tc.sourceJob,
					JobRunID:        tc.jobRunID1,
					TaskRunID:       tc.taskRunID1,
					EventsFilePath:  tc.eventFilePrefix + ".events-1.json",
					UserID:          whth.GetUserId(destType),
					TransformerURL:  transformerURL,
					Destination:     destination,
				}
				ts1.VerifyEvents(t)

				t.Log("verifying test case 2")
				ts2 := whth.TestConfig{
					WriteKey:        writeKey,
					Schema:          namespace,
					Tables:          tc.tables,
					SourceID:        sourceID,
					DestinationID:   destinationID,
					SourceJob:       tc.sourceJob,
					Config:          conf,
					WorkspaceID:     workspaceID,
					DestinationType: destType,
					JobsDB:          jobsDB,
					HTTPPort:        httpPort,
					Client:          sqlClient,
					JobRunID:        tc.jobRunID2,
					TaskRunID:       tc.taskRunID2,
					EventsFilePath:  tc.eventFilePrefix + ".events-2.json",
					UserID:          whth.GetUserId(destType),
					TransformerURL:  transformerURL,
					Destination:     destination,
				}
				ts2.VerifyEvents(t)

				t.Log("verifying schema")
				tc.verifySchema(t, db, namespace)

				t.Log("verifying records")
				tc.verifyRecords(t, db, sourceID, destinationID, namespace, ts2.JobRunID, ts2.TaskRunID)
			})
		}
	})

	t.Run("Validations", func(t *testing.T) {
		c := testcompose.New(t, compose.FilePaths([]string{"testdata/docker-compose.yml", "../testdata/docker-compose.minio.yml"}))
		c.Start(context.Background())

		mssqlPort := c.Port("mssql", 1433)
		minioEndpoint := fmt.Sprintf("localhost:%d", c.Port("minio", 9000))

		_ = pingMSSQL(t, context.Background(), fmt.Sprintf("sqlserver://%s:%s@%s:%d?TrustServerCertificate=true&database=%s&encrypt=disable",
			user, password, host, mssqlPort, database,
		))

		namespace := whth.RandSchema(destType)

		dest := backendconfig.DestinationT{
			ID: "test_destination_id",
			Config: map[string]any{
				"host":             host,
				"database":         database,
				"user":             user,
				"password":         password,
				"port":             strconv.Itoa(mssqlPort),
				"sslMode":          "disable",
				"namespace":        namespace,
				"bucketProvider":   whutils.MINIO,
				"bucketName":       bucketName,
				"accessKeyID":      accessKeyID,
				"secretAccessKey":  secretAccessKey,
				"useSSL":           false,
				"endPoint":         minioEndpoint,
				"syncFrequency":    "30",
				"useRudderStorage": false,
			},
			DestinationDefinition: backendconfig.DestinationDefinitionT{
				ID:          "1qvbUYC2xVQ7lvI9UUYkkM4IBt9",
				Name:        "MSSQL",
				DisplayName: "Microsoft SQL Server",
			},
			Name:       "mssql-demo",
			Enabled:    true,
			RevisionID: "test_destination_id",
		}
		whth.VerifyConfigurationTest(t, dest)
	})

	t.Run("Load Table", func(t *testing.T) {
		c := testcompose.New(t, compose.FilePaths([]string{"testdata/docker-compose.yml", "../testdata/docker-compose.minio.yml"}))
		c.Start(context.Background())

		mssqlPort := c.Port("mssql", 1433)
		minioEndpoint := fmt.Sprintf("localhost:%d", c.Port("minio", 9000))

		ctx := context.Background()
		namespace := whth.RandSchema(destType)

		schemaInUpload := model.TableSchema{
			"test_bool":     "boolean",
			"test_datetime": "datetime",
			"test_float":    "float",
			"test_int":      "int",
			"test_string":   "string",
			"id":            "string",
			"received_at":   "datetime",
		}
		schemaInWarehouse := model.TableSchema{
			"test_bool":           "boolean",
			"test_datetime":       "datetime",
			"test_float":          "float",
			"test_int":            "int",
			"test_string":         "string",
			"id":                  "string",
			"received_at":         "datetime",
			"extra_test_bool":     "boolean",
			"extra_test_datetime": "datetime",
			"extra_test_float":    "float",
			"extra_test_int":      "int",
			"extra_test_string":   "string",
		}

		warehouse := model.Warehouse{
			Source: backendconfig.SourceT{
				ID: "test_source_id",
			},
			Destination: backendconfig.DestinationT{
				ID: "test_destination_id",
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Name: destType,
				},
				Config: map[string]any{
					"host":             host,
					"database":         database,
					"user":             user,
					"password":         password,
					"port":             strconv.Itoa(mssqlPort),
					"sslMode":          "disable",
					"namespace":        "",
					"bucketProvider":   whutils.MINIO,
					"bucketName":       bucketName,
					"accessKeyID":      accessKeyID,
					"secretAccessKey":  secretAccessKey,
					"useSSL":           false,
					"endPoint":         minioEndpoint,
					"syncFrequency":    "30",
					"useRudderStorage": false,
				},
			},
			WorkspaceID: "test_workspace_id",
			Namespace:   namespace,
		}

		fm, err := filemanager.New(&filemanager.Settings{
			Provider: whutils.MINIO,
			Config: map[string]any{
				"bucketName":       bucketName,
				"accessKeyID":      accessKeyID,
				"secretAccessKey":  secretAccessKey,
				"endPoint":         minioEndpoint,
				"forcePathStyle":   true,
				"s3ForcePathStyle": true,
				"disableSSL":       true,
				"region":           region,
				"enableSSE":        false,
				"bucketProvider":   whutils.MINIO,
			},
			Conf: config.Default,
		})
		require.NoError(t, err)

		db := pingMSSQL(t, ctx, fmt.Sprintf("sqlserver://%s:%s@%s:%d?TrustServerCertificate=true&database=%s&encrypt=disable",
			user, password, host, mssqlPort, database,
		))

		t.Run("schema does not exists", func(t *testing.T) {
			tableName := "schema_not_exists_test_table"

			uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/load.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.Error(t, err)
			require.Nil(t, loadTableStat)
		})
		t.Run("table does not exists", func(t *testing.T) {
			tableName := "table_not_exists_test_table"

			uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/load.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			err = ms.CreateSchema(ctx)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.Error(t, err)
			require.Nil(t, loadTableStat)
		})
		t.Run("merge", func(t *testing.T) {
			tableName := "merge_test_table"

			t.Run("without dedup", func(t *testing.T) {
				uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/load.csv.gz", tableName)

				loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
				mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

				ms := mssql.New(config.New(), logger.NOP, stats.NOP)
				err := ms.Setup(ctx, warehouse, mockUploader)
				require.NoError(t, err)

				err = ms.CreateSchema(ctx)
				require.NoError(t, err)

				err = ms.CreateTable(ctx, tableName, schemaInWarehouse)
				require.NoError(t, err)

				loadTableStat, err := ms.LoadTable(ctx, tableName)
				require.NoError(t, err)
				require.Equal(t, loadTableStat.RowsInserted, int64(14))
				require.Equal(t, loadTableStat.RowsUpdated, int64(0))

				loadTableStat, err = ms.LoadTable(ctx, tableName)
				require.NoError(t, err)
				require.Equal(t, loadTableStat.RowsInserted, int64(0))
				require.Equal(t, loadTableStat.RowsUpdated, int64(14))

				records := whth.RetrieveRecordsFromWarehouse(t, db,
					fmt.Sprintf(`
						SELECT
						  id,
						  received_at,
						  test_bool,
						  test_datetime,
						  cast(test_float AS float) AS test_float,
						  test_int,
						  test_string
						FROM
						  %q.%q
						ORDER BY
						  id;
						`,
						namespace,
						tableName,
					),
				)
				require.Equal(t, records, whth.SampleTestRecords())
			})
			t.Run("with dedup", func(t *testing.T) {
				uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/dedup.csv.gz", tableName)

				loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
				mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

				ms := mssql.New(config.New(), logger.NOP, stats.NOP)
				err := ms.Setup(ctx, warehouse, mockUploader)
				require.NoError(t, err)

				err = ms.CreateSchema(ctx)
				require.NoError(t, err)

				err = ms.CreateTable(ctx, tableName, schemaInWarehouse)
				require.NoError(t, err)

				loadTableStat, err := ms.LoadTable(ctx, tableName)
				require.NoError(t, err)
				require.Equal(t, loadTableStat.RowsInserted, int64(0))
				require.Equal(t, loadTableStat.RowsUpdated, int64(14))

				records := whth.RetrieveRecordsFromWarehouse(t, db,
					fmt.Sprintf(`
						SELECT
						  id,
						  received_at,
						  test_bool,
						  test_datetime,
						  cast(test_float AS float) AS test_float,
						  test_int,
						  test_string
						FROM
						  %q.%q
						ORDER BY
						  id;
						`,
						namespace,
						tableName,
					),
				)
				require.Equal(t, records, whth.DedupTestRecords())
			})
		})
		t.Run("load file does not exists", func(t *testing.T) {
			tableName := "load_file_not_exists_test_table"

			loadFiles := []whutils.LoadFile{{
				Location: "http://localhost:1234/testbucket/rudder-warehouse-load-objects/load_file_not_exists_test_table/test_source_id/f31af97e-03e8-46d0-8a1a-1786cb85b22c-load_file_not_exists_test_table/load.csv.gz",
			}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			err = ms.CreateSchema(ctx)
			require.NoError(t, err)

			err = ms.CreateTable(ctx, tableName, schemaInWarehouse)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.Error(t, err)
			require.Nil(t, loadTableStat)
		})
		t.Run("mismatch in number of columns", func(t *testing.T) {
			tableName := "mismatch_columns_test_table"

			uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/mismatch-columns.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			err = ms.CreateSchema(ctx)
			require.NoError(t, err)

			err = ms.CreateTable(ctx, tableName, schemaInWarehouse)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.Error(t, err)
			require.Nil(t, loadTableStat)
		})
		t.Run("mismatch in schema", func(t *testing.T) {
			tableName := "mismatch_schema_test_table"

			uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/mismatch-schema.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			err = ms.CreateSchema(ctx)
			require.NoError(t, err)

			err = ms.CreateTable(ctx, tableName, schemaInWarehouse)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.NoError(t, err)
			require.Equal(t, loadTableStat.RowsInserted, int64(14))
			require.Equal(t, loadTableStat.RowsUpdated, int64(0))

			records := whth.RetrieveRecordsFromWarehouse(t, db,
				fmt.Sprintf(`
					SELECT
					  id,
					  received_at,
					  test_bool,
					  test_datetime,
					  cast(test_float AS float) AS test_float,
					  test_int,
					  test_string
					FROM
					  %q.%q
					ORDER BY
					  id;
					`,
					namespace,
					tableName,
				),
			)
			require.Equal(t, records, whth.MismatchSchemaTestRecords())
		})
		t.Run("discards", func(t *testing.T) {
			tableName := whutils.DiscardsTable

			uploadOutput := whth.UploadLoadFile(t, fm, "../testdata/discards.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, whutils.DiscardsSchema, whutils.DiscardsSchema)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			err := ms.Setup(ctx, warehouse, mockUploader)
			require.NoError(t, err)

			err = ms.CreateSchema(ctx)
			require.NoError(t, err)

			err = ms.CreateTable(ctx, tableName, whutils.DiscardsSchema)
			require.NoError(t, err)

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.NoError(t, err)
			require.Equal(t, loadTableStat.RowsInserted, int64(6))
			require.Equal(t, loadTableStat.RowsUpdated, int64(0))

			records := whth.RetrieveRecordsFromWarehouse(t, db,
				fmt.Sprintf(`
					SELECT
					  column_name,
					  column_value,
					  reason,
					  received_at,
					  row_id,
					  table_name,
					  uuid_ts
					FROM
					  %q.%q
					ORDER BY row_id ASC;
				`,
					namespace,
					tableName,
				),
			)
			require.Equal(t, records, whth.DiscardTestRecords())
		})
		t.Run("varchar max length", func(t *testing.T) {
			tableName := "varchar_max_length_test_table"
			smallString, bigString, biggerString := strings.Repeat("a", 512), strings.Repeat("a", 8000), strings.Repeat("a", 65535)

			uploadOutput := whth.UploadLoadFile(t, fm, "testdata/load.maxvarchar.csv.gz", tableName)

			loadFiles := []whutils.LoadFile{{Location: uploadOutput.Location}}
			mockUploader := newMockUploader(t, loadFiles, tableName, schemaInUpload, schemaInWarehouse)

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			require.NoError(t, ms.Setup(ctx, warehouse, mockUploader))
			require.NoError(t, ms.CreateSchema(ctx))
			require.NoError(t, ms.CreateTable(ctx, tableName, schemaInWarehouse))

			loadTableStat, err := ms.LoadTable(ctx, tableName)
			require.NoError(t, err)
			require.Equal(t, loadTableStat.RowsInserted, int64(14))
			require.Equal(t, loadTableStat.RowsUpdated, int64(0))

			records := whth.RetrieveRecordsFromWarehouse(t, db,
				fmt.Sprintf(`
						SELECT
						  id,
						  received_at,
						  test_bool,
						  test_datetime,
						  cast(test_float AS float) AS test_float,
						  test_int,
						  test_string
						FROM
						  %q.%q
						ORDER BY
						  id;
						`,
					namespace,
					tableName,
				),
			)
			require.Equal(t, records, [][]string{
				{"6734e5db-f918-4efe-1421-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"6734e5db-f918-4efe-2314-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"6734e5db-f918-4efe-2352-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
				{"6734e5db-f918-4efe-2414-872f66e235c5", "2022-12-15T06:53:49Z", "false", "2022-12-15T06:53:49Z", "126.75", "126", smallString},
				{"6734e5db-f918-4efe-3555-872f66e235c5", "2022-12-15T06:53:49Z", "false", "", "", "", ""},
				{"6734e5db-f918-4efe-5152-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", smallString},
				{"6734e5db-f918-4efe-5323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-1212-872f66e235c5", "2022-12-15T06:53:49Z", "true", "2022-12-15T06:53:49Z", "125.75", "125", smallString},
				{"7274e5db-f918-4efe-1454-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"7274e5db-f918-4efe-1511-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-2323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"7274e5db-f918-4efe-4524-872f66e235c5", "2022-12-15T06:53:49Z", "true", "", "", "", ""},
				{"7274e5db-f918-4efe-5151-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", smallString},
				{"7274e5db-f918-4efe-5322-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
			})

			t.Log("Test varchar for big string (8000)")
			_, err = db.ExecContext(ctx, "ALTER TABLE "+namespace+"."+tableName+" ALTER COLUMN test_string VARCHAR(8000);")
			require.NoError(t, err)

			loadTableStat, err = ms.LoadTable(ctx, tableName)
			require.NoError(t, err)
			require.Equal(t, loadTableStat.RowsInserted, int64(0))
			require.Equal(t, loadTableStat.RowsUpdated, int64(14))

			records = whth.RetrieveRecordsFromWarehouse(t, db,
				fmt.Sprintf(`
						SELECT
						  id,
						  received_at,
						  test_bool,
						  test_datetime,
						  cast(test_float AS float) AS test_float,
						  test_int,
						  test_string
						FROM
						  %q.%q
						ORDER BY
						  id;
						`,
					namespace,
					tableName,
				),
			)
			require.Equal(t, records, [][]string{
				{"6734e5db-f918-4efe-1421-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"6734e5db-f918-4efe-2314-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"6734e5db-f918-4efe-2352-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
				{"6734e5db-f918-4efe-2414-872f66e235c5", "2022-12-15T06:53:49Z", "false", "2022-12-15T06:53:49Z", "126.75", "126", bigString},
				{"6734e5db-f918-4efe-3555-872f66e235c5", "2022-12-15T06:53:49Z", "false", "", "", "", ""},
				{"6734e5db-f918-4efe-5152-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", bigString},
				{"6734e5db-f918-4efe-5323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-1212-872f66e235c5", "2022-12-15T06:53:49Z", "true", "2022-12-15T06:53:49Z", "125.75", "125", bigString},
				{"7274e5db-f918-4efe-1454-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"7274e5db-f918-4efe-1511-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-2323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"7274e5db-f918-4efe-4524-872f66e235c5", "2022-12-15T06:53:49Z", "true", "", "", "", ""},
				{"7274e5db-f918-4efe-5151-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", bigString},
				{"7274e5db-f918-4efe-5322-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
			})

			t.Log("Test varchar for bigger string (65535)")
			_, err = db.ExecContext(ctx, "ALTER TABLE "+namespace+"."+tableName+" ALTER COLUMN test_string VARCHAR(MAX);")
			require.NoError(t, err)

			loadTableStat, err = ms.LoadTable(ctx, tableName)
			require.NoError(t, err)
			require.Equal(t, loadTableStat.RowsInserted, int64(0))
			require.Equal(t, loadTableStat.RowsUpdated, int64(14))

			records = whth.RetrieveRecordsFromWarehouse(t, db,
				fmt.Sprintf(`
						SELECT
						  id,
						  received_at,
						  test_bool,
						  test_datetime,
						  cast(test_float AS float) AS test_float,
						  test_int,
						  test_string
						FROM
						  %q.%q
						ORDER BY
						  id;
						`,
					namespace,
					tableName,
				),
			)
			require.Equal(t, records, [][]string{
				{"6734e5db-f918-4efe-1421-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"6734e5db-f918-4efe-2314-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"6734e5db-f918-4efe-2352-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
				{"6734e5db-f918-4efe-2414-872f66e235c5", "2022-12-15T06:53:49Z", "false", "2022-12-15T06:53:49Z", "126.75", "126", biggerString},
				{"6734e5db-f918-4efe-3555-872f66e235c5", "2022-12-15T06:53:49Z", "false", "", "", "", ""},
				{"6734e5db-f918-4efe-5152-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", biggerString},
				{"6734e5db-f918-4efe-5323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-1212-872f66e235c5", "2022-12-15T06:53:49Z", "true", "2022-12-15T06:53:49Z", "125.75", "125", biggerString},
				{"7274e5db-f918-4efe-1454-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "125", ""},
				{"7274e5db-f918-4efe-1511-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", ""},
				{"7274e5db-f918-4efe-2323-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "125.75", "", ""},
				{"7274e5db-f918-4efe-4524-872f66e235c5", "2022-12-15T06:53:49Z", "true", "", "", "", ""},
				{"7274e5db-f918-4efe-5151-872f66e235c5", "2022-12-15T06:53:49Z", "", "", "", "", biggerString},
				{"7274e5db-f918-4efe-5322-872f66e235c5", "2022-12-15T06:53:49Z", "", "2022-12-15T06:53:49Z", "", "", ""},
			})
		})

		t.Run("prevents SQL injection via malicious identifiers", func(t *testing.T) {
			dropVictim := `; DROP TABLE victim_secrets; --`
			maliciousNamespace := `evil_ns]'` + dropVictim
			maliciousTable := `evil_table]` + dropVictim
			maliciousColumn := `evil_col] int)` + dropVictim
			addedColumn := `added_col] int)` + dropVictim
			backslashColumn := `evil_bs\`

			maliciousSchema := model.TableSchema{"id": "string", maliciousColumn: "string", backslashColumn: "string"}

			maliciousWarehouse := warehouse
			maliciousWarehouse.Namespace = maliciousNamespace

			ms := mssql.New(config.New(), logger.NOP, stats.NOP)
			require.NoError(t, ms.Setup(ctx, maliciousWarehouse, newMockUploader(t, nil, maliciousTable, maliciousSchema, maliciousSchema)))

			require.NoError(t, ms.CreateSchema(ctx))
			// Victim (control) table created through the manager itself.
			require.NoError(t, ms.CreateTable(ctx, "victim_secrets", model.TableSchema{"id": "string"}))
			require.NoError(t, ms.CreateTable(ctx, maliciousTable, maliciousSchema))
			require.NoError(t, ms.AddColumns(ctx, maliciousTable, []whutils.ColumnInfo{{Name: addedColumn, Type: "string"}}))

			// Re-running must be a no-op: the OBJECT_ID existence guard has to resolve
			// the bracket-quoted name. If it uses the raw name it returns NULL for a
			// name needing quoting (] and spaces here), the guard fails open, and the
			// CREATE/ALTER re-runs and errors ("already an object named" / duplicate column).
			require.NoError(t, ms.CreateTable(ctx, maliciousTable, maliciousSchema), "CreateTable must be idempotent - existence guard must match the quoted name")
			require.NoError(t, ms.AddColumns(ctx, maliciousTable, []whutils.ColumnInfo{{Name: addedColumn, Type: "string"}}), "AddColumns must be idempotent - existence guard must match the quoted name")

			// FetchSchema round-trips the stored identifiers - dialect-agnostic verification.
			schema, err := ms.FetchSchema(ctx)
			require.NoError(t, err)
			require.Contains(t, schema, "victim_secrets", "victim table must survive - the injection executed")
			require.Contains(t, schema, maliciousTable, "malicious table must be created verbatim")
			require.Contains(t, schema[maliciousTable], maliciousColumn)
			require.Contains(t, schema[maliciousTable], backslashColumn, "trailing-backslash column must round-trip verbatim")
			require.Contains(t, schema[maliciousTable], addedColumn)

			// DropTable must also quote the identifier - a broken drop would inject a second DROP.
			require.NoError(t, ms.DropTable(ctx, maliciousTable))
			schema, err = ms.FetchSchema(ctx)
			require.NoError(t, err)
			require.Contains(t, schema, "victim_secrets", "victim table must survive DropTable injection")
			require.NotContains(t, schema, maliciousTable, "malicious table should have been dropped")

			// Cleanup drops dangling staging tables: the lookup escapes the namespace as a string
			// literal and the drop quotes the staging table name, so both must handle quotes and
			// brackets in the names. Cleanup also closes the connection, so this runs last.
			danglingStagingTable := whutils.StagingTablePrefix(destType) + `evil_table]'` + dropVictim
			require.NoError(t, ms.CreateTable(ctx, danglingStagingTable, model.TableSchema{"id": "string"}))
			ms.Cleanup(ctx)
			var danglingCount int
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = @p1 AND table_name = @p2`,
				maliciousNamespace, danglingStagingTable,
			).Scan(&danglingCount))
			require.Zero(t, danglingCount, "dangling staging table must be dropped by Cleanup")
		})
	})
}

func TestProcessColumnValue(t *testing.T) {
	testCases := []struct {
		name          string
		data          string
		dataType      string
		varcharLength int
		expectedValue any
		wantError     bool
	}{
		{
			name:      "invalid integer",
			data:      "1.01",
			dataType:  model.IntDataType,
			wantError: true,
		},
		{
			name:          "valid integer",
			data:          "1",
			dataType:      model.IntDataType,
			expectedValue: int64(1),
		},
		{
			name:      "invalid float",
			data:      "test",
			dataType:  model.FloatDataType,
			wantError: true,
		},
		{
			name:          "valid float",
			data:          "1.01",
			dataType:      model.FloatDataType,
			expectedValue: 1.01,
		},
		{
			name:      "invalid boolean",
			data:      "test",
			dataType:  model.BooleanDataType,
			wantError: true,
		},
		{
			name:          "valid boolean",
			data:          "true",
			dataType:      model.BooleanDataType,
			expectedValue: true,
		},
		{
			name:      "invalid datetime",
			data:      "1",
			dataType:  model.DateTimeDataType,
			wantError: true,
		},
		{
			name:          "valid datetime",
			data:          "2020-01-01T00:00:00Z",
			dataType:      model.DateTimeDataType,
			expectedValue: time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:          "valid string",
			data:          "test",
			dataType:      model.StringDataType,
			expectedValue: "test",
		},
		{
			name:          "valid string exceeding max length when varcharMaxlength is not set",
			data:          strings.Repeat("test", 200),
			dataType:      model.StringDataType,
			expectedValue: strings.Repeat("test", 128),
		},
		{
			name:          "valid string exceeding max length when varcharMaxlength is set",
			data:          strings.Repeat("test", 200),
			dataType:      model.StringDataType,
			varcharLength: 1024,
			expectedValue: strings.Repeat("test", 200),
		},
		{
			name:          "valid string with diacritics",
			data:          "tést",
			dataType:      model.StringDataType,
			expectedValue: []byte{0x74, 0x0, 0xe9, 0x0, 0x73, 0x0, 0x74, 0x0},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			value, err := mssql.ProcessColumnValue(tc.data, tc.dataType, tc.varcharLength)
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.EqualValues(t, tc.expectedValue, value)
			require.NoError(t, err)
		})
	}
}

func newMockUploader(
	t testing.TB,
	loadFiles []whutils.LoadFile,
	tableName string,
	schemaInUpload model.TableSchema,
	schemaInWarehouse model.TableSchema,
) whutils.Uploader {
	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	mockUploader := mockuploader.NewMockUploader(ctrl)
	mockUploader.EXPECT().UseRudderStorage().Return(false).AnyTimes()
	mockUploader.EXPECT().GetLoadFilesMetadata(gomock.Any(), gomock.Any()).Return(loadFiles, nil).AnyTimes()
	mockUploader.EXPECT().GetTableSchemaInUpload(tableName).Return(schemaInUpload).AnyTimes()
	mockUploader.EXPECT().GetTableSchemaInWarehouse(tableName).Return(schemaInWarehouse).AnyTimes()

	return mockUploader
}

func pingMSSQL(t testing.TB, ctx context.Context, dsn string) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlserver", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	require.Eventually(t, func() bool {
		if err := db.PingContext(ctx); err != nil {
			t.Log("Ping failed:", err)
			return false
		}
		return true
	}, time.Minute, time.Second)

	return db
}
