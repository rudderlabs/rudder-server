package redshift

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	sqlconnectconfig "github.com/rudderlabs/sqlconnect-go/sqlconnect/config"

	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
	"github.com/rudderlabs/rudder-server/warehouse/client"
	sqlmiddleware "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/tunnelling"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/types"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/logfield"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

var errorsMappings = []model.JobError{
	{
		Type:   model.AlterColumnError,
		Format: regexp.MustCompile(`pq: cannot alter type of a column used by a view or rule`),
	},
	{
		Type:   model.InsufficientResourceError,
		Format: regexp.MustCompile(`pq: Disk Full`),
	},
	{
		Type:   model.PermissionError,
		Format: regexp.MustCompile(`redshift set query_group error : EOF`),
	},
	{
		Type:   model.ConcurrentQueriesError,
		Format: regexp.MustCompile(`pq: 1023`),
	},
	{
		Type:   model.ColumnSizeError,
		Format: regexp.MustCompile(`pq: Value too long for character type`),
	},
	{
		Type:   model.PermissionError,
		Format: regexp.MustCompile(`pq: permission denied for database`),
	},
	{
		Type:   model.PermissionError,
		Format: regexp.MustCompile(`pq: must be owner of relation`),
	},
	{
		Type:   model.ResourceNotFoundError,
		Format: regexp.MustCompile(`pq: Cannot execute write query because system is in resize mode`),
	},
	{
		Type:   model.PermissionError,
		Format: regexp.MustCompile(`pq: SSL is not enabled on the server`),
	},
	{
		Type:   model.ResourceNotFoundError,
		Format: regexp.MustCompile(`Bucket .* not found`),
	},
	{
		Type:   model.ColumnCountError,
		Format: regexp.MustCompile(`pq: tables can have at most 1600 columns`),
	},
}

const (
	rudderStringLength = 512
	provider           = warehouseutils.RS
	tableNameLimit     = 127
)

var dataTypesMap = map[string]string{
	"boolean":  "boolean encode runlength",
	"int":      "bigint",
	"bigint":   "bigint",
	"float":    "double precision",
	"string":   "varchar(65535)",
	"text":     "varchar(65535)",
	"datetime": "timestamp",
	"json":     "super",
}

var dataTypesMapToRudder = map[string]string{
	"int":                         "int",
	"int2":                        "int",
	"int4":                        "int",
	"int8":                        "int",
	"bigint":                      "int",
	"float":                       "float",
	"float4":                      "float",
	"float8":                      "float",
	"numeric":                     "float",
	"double precision":            "float",
	"boolean":                     "boolean",
	"bool":                        "boolean",
	"text":                        "string",
	"character varying":           "string",
	"nchar":                       "string",
	"bpchar":                      "string",
	"character":                   "string",
	"nvarchar":                    "string",
	"string":                      "string",
	"date":                        "datetime",
	"timestamp without time zone": "datetime",
	"timestamp with time zone":    "datetime",
	"super":                       "json",
}

var primaryKeyMap = map[string]string{
	warehouseutils.UsersTable:      "id",
	warehouseutils.IdentifiesTable: "id",
	warehouseutils.DiscardsTable:   "row_id",
}

// copyCredentialsRegex masks the credentials the COPY command carries, before the
// middleware logs the statement. The credentials are interpolated without escaping,
// so a credential containing a quote ends the match early and leaves its tail in the
// log; such a statement is also malformed SQL, so the COPY fails either way.
var copyCredentialsRegex = map[string]string{
	"ACCESS_KEY_ID '[^']*'":     "ACCESS_KEY_ID '***'",
	"SECRET_ACCESS_KEY '[^']*'": "SECRET_ACCESS_KEY '***'",
	"SESSION_TOKEN '[^']*'":     "SESSION_TOKEN '***'",
}

var partitionKeyMap = map[string]string{
	warehouseutils.UsersTable:      "id",
	warehouseutils.IdentifiesTable: "id",
	warehouseutils.DiscardsTable:   "row_id, column_name, table_name",
}

type Redshift struct {
	DB             *sqlmiddleware.DB
	Namespace      string
	Warehouse      model.Warehouse
	Uploader       warehouseutils.Uploader
	connectTimeout time.Duration
	conf           *config.Config
	logger         logger.Logger
	stats          stats.Stats

	config struct {
		allowMerge                    bool
		slowQueryThreshold            time.Duration
		dedupWindow                   bool
		dedupWindowInHours            time.Duration
		skipDedupDestinationIDs       []string
		skipComputingUserLatestTraits bool
		enableDeleteByJobs            bool
		loadByFolderPath              bool
	}
}

type s3ManifestEntryMetadata struct {
	ContentLength int64 `json:"content_length"`
}

type s3ManifestEntry struct {
	Url       string                  `json:"url"`
	Mandatory bool                    `json:"mandatory"`
	Metadata  s3ManifestEntryMetadata `json:"meta"`
}

type s3Manifest struct {
	Entries []s3ManifestEntry `json:"entries"`
}

func New(conf *config.Config, log logger.Logger, stat stats.Stats) *Redshift {
	rs := &Redshift{}

	rs.conf = conf
	rs.logger = log.Child("integrations").Child("redshift")
	rs.stats = stat

	rs.config.allowMerge = conf.GetBoolVar(true, "Warehouse.redshift.allowMerge")
	rs.config.dedupWindow = conf.GetBoolVar(false, "Warehouse.redshift.dedupWindow")
	rs.config.dedupWindowInHours = conf.GetDurationVar(720, time.Hour, "Warehouse.redshift.dedupWindowInHours")
	rs.config.skipDedupDestinationIDs = conf.GetStringSliceVar(nil, "Warehouse.redshift.skipDedupDestinationIDs")
	rs.config.skipComputingUserLatestTraits = conf.GetBoolVar(false, "Warehouse.redshift.skipComputingUserLatestTraits")
	rs.config.enableDeleteByJobs = conf.GetBoolVar(false, "Warehouse.redshift.enableDeleteByJobs")
	rs.config.slowQueryThreshold = conf.GetDurationVar(5, time.Minute, "Warehouse.redshift.slowQueryThreshold")
	rs.config.loadByFolderPath = conf.GetBoolVar(false, "Warehouse.redshift.loadByFolderPath")
	return rs
}

// getRSDataType gets datatype for rs which is mapped with RudderStack datatype
func getRSDataType(columnType string) string {
	return dataTypesMap[columnType]
}

func ColumnsWithDataTypes(columns model.TableSchema, prefix string) string {
	// TODO: do we need sorted order here?
	var keys []string
	for colName := range columns {
		keys = append(keys, colName)
	}
	sort.Strings(keys)

	var arr []string
	for _, name := range keys {
		arr = append(arr, fmt.Sprintf(`%s %s`, warehouseutils.DoubleQuoteIdentifier(prefix+name), getRSDataType(columns[name])))
	}
	return strings.Join(arr, ",")
}

func (rs *Redshift) CreateTable(ctx context.Context, tableName string, columns model.TableSchema) (err error) {
	name := warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName)
	sortKeyField := "received_at"
	if _, ok := columns["received_at"]; !ok {
		sortKeyField = "uuid_ts"
		if _, ok = columns["uuid_ts"]; !ok {
			sortKeyField = "id"
		}
	}
	var distKeySql string
	if _, ok := columns["id"]; ok {
		distKeySql = `DISTSTYLE KEY DISTKEY("id")`
	}
	sqlStatement := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s ( %v ) %s SORTKEY(%s) `, name, ColumnsWithDataTypes(columns, ""), distKeySql, warehouseutils.DoubleQuoteIdentifier(sortKeyField))
	rs.logger.Infon("Creating table in redshift",
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField(logfield.Query, sqlStatement),
	)
	_, err = rs.DB.ExecContext(ctx, sqlStatement)
	return err
}

func (rs *Redshift) DropTable(ctx context.Context, tableName string) (err error) {
	sqlStatement := fmt.Sprintf(`DROP TABLE %s`, warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName))
	rs.logger.Infon("RS: Dropping table in redshift",
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField(logfield.Query, sqlStatement),
	)
	_, err = rs.DB.ExecContext(ctx, sqlStatement)
	return err
}

func (rs *Redshift) schemaExists(ctx context.Context) (exists bool, err error) {
	sqlStatement := `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1);`
	err = rs.DB.QueryRowContext(ctx, sqlStatement, rs.Namespace).Scan(&exists)
	return exists, err
}

func (rs *Redshift) AddColumns(ctx context.Context, tableName string, columnsInfo []warehouseutils.ColumnInfo) error {
	for _, columnInfo := range columnsInfo {
		columnType := getRSDataType(columnInfo.Type)
		query := fmt.Sprintf(`
				ALTER TABLE
				  %s
				ADD
				  COLUMN %s %s;
		`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName),
			warehouseutils.DoubleQuoteIdentifier(columnInfo.Name),
			columnType,
		)
		rs.logger.Infon("RS: Adding column",
			logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
			logger.NewStringField(logfield.TableName, tableName),
			logger.NewStringField(logfield.Query, query),
		)

		if _, err := rs.DB.ExecContext(ctx, query); err != nil {
			if CheckAndIgnoreColumnAlreadyExistError(err) {
				rs.logger.Infon("column already exists",
					logger.NewStringField(logfield.SourceID, rs.Warehouse.Source.ID),
					logger.NewStringField(logfield.SourceType, rs.Warehouse.Source.SourceDefinition.Name),
					logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
					logger.NewStringField(logfield.DestinationType, rs.Warehouse.Destination.DestinationDefinition.Name),
					logger.NewStringField(logfield.WorkspaceID, rs.Warehouse.WorkspaceID),
					logger.NewStringField(logfield.Schema, rs.Namespace),
					logger.NewStringField(logfield.TableName, tableName),
					logger.NewStringField(logfield.ColumnName, columnInfo.Name),
					logger.NewStringField(logfield.ColumnType, columnType),
					logger.NewStringField(logfield.Error, err.Error()),
					logger.NewStringField(logfield.Query, query),
				)
				continue
			}

			return err
		}
	}
	return nil
}

func CheckAndIgnoreColumnAlreadyExistError(err error) bool {
	if err != nil {
		if e, ok := errors.AsType[*pq.Error](err); ok {
			if e.Code == "42701" {
				return true
			}
		}
		return false
	}
	return true
}

func (rs *Redshift) DeleteBy(ctx context.Context, tableNames []string, params warehouseutils.DeleteByParams) (err error) {
	rs.logger.Infon("RS: Cleaning up tables in redshift",
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField("tableNames", strings.Join(tableNames, ",")),
		logger.NewStringField("jobRunId", params.JobRunId),
		logger.NewStringField("taskRunId", params.TaskRunId),
		logger.NewStringField("sourceId", params.SourceId),
		logger.NewTimeField("startTime", params.StartTime),
	)
	rs.logger.Infon("RS: Flag for enableDeleteByJobs",
		logger.NewBoolField("enableDeleteByJobs", rs.config.enableDeleteByJobs),
	)
	for _, tb := range tableNames {
		sqlStatement := fmt.Sprintf(`DELETE FROM %[1]s WHERE
			%[2]s <> $1 AND
			%[3]s <> $2 AND
			%[4]s = $3 AND
			%[5]s < $4`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tb),
			warehouseutils.DoubleQuoteIdentifier("context_sources_job_run_id"),
			warehouseutils.DoubleQuoteIdentifier("context_sources_task_run_id"),
			warehouseutils.DoubleQuoteIdentifier("context_source_id"),
			warehouseutils.DoubleQuoteIdentifier("received_at"),
		)

		rs.logger.Infon("RS: Deleting rows in table in redshift",
			logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		)
		rs.logger.Infon("RS: Executing query", logger.NewStringField(logfield.Query, sqlStatement))

		if rs.config.enableDeleteByJobs {
			_, err = rs.DB.ExecContext(ctx, sqlStatement,
				params.JobRunId,
				params.TaskRunId,
				params.SourceId,
				params.StartTime,
			)
			if err != nil {
				rs.logger.Errorn("Error in executing the query", obskit.Error(err))
				return err
			}
		}

	}
	return nil
}

func (rs *Redshift) createSchema(ctx context.Context) (err error) {
	sqlStatement := fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, warehouseutils.DoubleQuoteIdentifier(rs.Namespace))
	rs.logger.Infon("Creating schema name in redshift",
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField(logfield.Query, sqlStatement),
	)
	_, err = rs.DB.ExecContext(ctx, sqlStatement)
	return err
}

// generateManifest uploads the manifest of the table's load files, and returns its location and theirs.
func (rs *Redshift) generateManifest(ctx context.Context, tableName string) (manifestLocation string, loadFileLocations []string, err error) {
	metadata, err := rs.Uploader.GetLoadFilesMetadata(
		ctx,
		warehouseutils.GetLoadFilesOptions{
			Table: tableName,
		},
	)
	if err != nil {
		return "", nil, err
	}
	loadFiles := warehouseutils.GetS3Locations(metadata)

	entries := lo.Map(loadFiles, func(loadFile warehouseutils.LoadFile, index int) s3ManifestEntry {
		manifestEntry := s3ManifestEntry{
			Url:       loadFile.Location,
			Mandatory: true,
		}

		// add contentLength to manifest entry if it exists
		contentLength := gjson.Get(string(loadFile.Metadata), "content_length")
		if contentLength.Exists() {
			manifestEntry.Metadata.ContentLength = contentLength.Int()
		}

		return manifestEntry
	})

	manifestJSON, err := jsonrs.Marshal(&s3Manifest{
		Entries: entries,
	})
	if err != nil {
		return "", nil, fmt.Errorf("marshalling manifest: %v", err)
	}

	tmpDirPath, err := misc.GetTmpDir()
	if err != nil {
		panic(err)
	}

	localManifestPath := tmpDirPath + "/" + misc.RudderRedshiftManifests + "/" + misc.FastUUID().String()
	err = os.MkdirAll(filepath.Dir(localManifestPath), os.ModePerm)
	if err != nil {
		return "", nil, fmt.Errorf("creating manifest directory: %v", err)
	}

	defer func() {
		misc.RemoveFilePaths(localManifestPath)
	}()

	err = os.WriteFile(localManifestPath, manifestJSON, 0o644)
	if err != nil {
		return "", nil, fmt.Errorf("writing manifest to file: %v", err)
	}

	file, err := os.Open(localManifestPath)
	if err != nil {
		return "", nil, fmt.Errorf("opening manifest file: %v", err)
	}
	defer func() { _ = file.Close() }()

	if err := testconfig.CheckDestinationStorage(rs.conf, rs.stats, &rs.Warehouse.Destination, warehouseutils.S3, rs.Uploader.UseRudderStorage()); err != nil {
		return "", nil, fmt.Errorf("creating uploader: %w", err)
	}
	uploader, err := filemanager.New(&filemanager.Settings{
		Provider: warehouseutils.S3,
		Config: misc.GetObjectStorageConfig(misc.ObjectStorageOptsT{
			Provider:         warehouseutils.S3,
			Config:           rs.Warehouse.Destination.Config,
			UseRudderStorage: rs.Uploader.UseRudderStorage(),
			WorkspaceID:      rs.Warehouse.Destination.WorkspaceID,
		}),
		Conf: rs.conf,
	})
	if err != nil {
		return "", nil, fmt.Errorf("creating uploader: %w", err)
	}

	uploadOutput, err := uploader.Upload(
		ctx, file, misc.RudderRedshiftManifests,
		rs.Warehouse.Source.ID, rs.Warehouse.Destination.ID,
		time.Now().Format("01-02-2006"), tableName,
		misc.FastUUID().String(),
	)
	if err != nil {
		return "", nil, fmt.Errorf("uploading manifest file: %w", err)
	}

	return uploadOutput.Location, lo.Map(loadFiles, func(loadFile warehouseutils.LoadFile, _ int) string { return loadFile.Location }), nil
}

func (rs *Redshift) dropStagingTables(ctx context.Context, stagingTableNames []string) {
	for _, stagingTableName := range stagingTableNames {
		rs.logger.Infon("WH: dropping table",
			logger.NewStringField(logfield.TableName, stagingTableName),
		)
		_, err := rs.DB.ExecContext(ctx, fmt.Sprintf(`DROP TABLE %s`, warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName)))
		if err != nil {
			rs.logger.Errorn("WH: RS: Error dropping staging tables in redshift", obskit.Error(err))
		}
	}
}

func (rs *Redshift) createStagingTable(ctx context.Context, sourceTableName string) (string, error) {
	stagingTableName := warehouseutils.StagingTableName(
		provider,
		sourceTableName,
		tableNameLimit,
	)
	rs.logger.Debugn("creating staging table")
	createStagingTableStmt := fmt.Sprintf(`CREATE TABLE %[1]s (LIKE %[2]s INCLUDING DEFAULTS);`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, sourceTableName),
	)
	if _, err := rs.DB.ExecContext(ctx, createStagingTableStmt); err != nil {
		return "", err
	}
	return stagingTableName, nil
}

func (rs *Redshift) loadTable(
	ctx context.Context,
	tableName string,
	tableSchemaInUpload,
	tableSchemaAfterUpload model.TableSchema,
	skipTempTableDelete bool,
) (*types.LoadTableStats, string, error) {
	shouldMerge := rs.ShouldMerge(tableName)
	log := rs.logger.Withn(
		logger.NewStringField(logfield.SourceID, rs.Warehouse.Source.ID),
		logger.NewStringField(logfield.SourceType, rs.Warehouse.Source.SourceDefinition.Name),
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField(logfield.DestinationType, rs.Warehouse.Destination.DestinationDefinition.Name),
		logger.NewStringField(logfield.WorkspaceID, rs.Warehouse.WorkspaceID),
		logger.NewStringField(logfield.Namespace, rs.Namespace),
		logger.NewStringField(logfield.TableName, tableName),
		logger.NewBoolField(logfield.ShouldMerge, shouldMerge),
	)
	log.Infon("started loading")

	strKeys := warehouseutils.GetColumnsFromTableSchema(tableSchemaInUpload)
	sort.Strings(strKeys)

	// Users table still needs to be deduped by partition key.
	// In case of users table, staging table should be created, so that users table can be deduped by partition key
	if !shouldMerge && tableName != warehouseutils.UsersTable {
		err := rs.copyIntoLoadTable(ctx, rs.DB, tableName, tableName, strKeys)
		if err != nil {
			return nil, "", fmt.Errorf("copy into load table: %w", err)
		}
		return &types.LoadTableStats{}, "", nil
	}

	stagingTableName, err := rs.createStagingTable(ctx, tableName)
	if err != nil {
		return nil, "", fmt.Errorf("creating staging table: %w", err)
	}

	if !skipTempTableDelete {
		defer func() {
			rs.dropStagingTables(ctx, []string{stagingTableName})
		}()
	}

	txn, err := rs.DB.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		return nil, "", fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = txn.Rollback()
		}
	}()

	log.Infon("loading data into staging table")
	err = rs.copyIntoLoadTable(
		ctx, txn, tableName, stagingTableName,
		strKeys,
	)
	if err != nil {
		return nil, "", fmt.Errorf("loading data into staging table: %w", err)
	}

	var (
		rowsDeletedResult, rowsInsertedResult sql.Result
		rowsDeleted, rowsInserted             int64
	)
	if shouldMerge {
		log.Infon("deleting from load table")
		rowsDeletedResult, err = rs.deleteFromLoadTable(
			ctx, txn, tableName,
			stagingTableName, tableSchemaAfterUpload,
		)
		if err != nil {
			return nil, "", fmt.Errorf("delete from load table: %w", err)
		}
	}

	log.Infon("inserting into load table")
	rowsInsertedResult, err = rs.insertIntoLoadTable(
		ctx, txn, tableName,
		stagingTableName, strKeys,
	)
	if err != nil {
		return nil, "", fmt.Errorf("insert into: %w", err)
	}

	log.Debugn("committing transaction")
	if err = txn.Commit(); err != nil {
		return nil, "", fmt.Errorf("commit transaction: %w", err)
	}

	if rowsDeletedResult != nil {
		rowsDeleted, err = rowsDeletedResult.RowsAffected()
		if err != nil {
			return nil, "", fmt.Errorf("getting rows affected: %w", err)
		}
	}
	if rowsInsertedResult != nil {
		rowsInserted, err = rowsInsertedResult.RowsAffected()
		if err != nil {
			return nil, "", fmt.Errorf("getting rows affected: %w", err)
		}
	}

	log.Infon("completed loading")

	return &types.LoadTableStats{
		RowsInserted: rowsInserted - rowsDeleted,
		RowsUpdated:  rowsDeleted,
	}, stagingTableName, nil
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (rs *Redshift) copyIntoLoadTable(
	ctx context.Context,
	sqlExecer sqlExecer,
	tableName string,
	stagingTableName string,
	strKeys []string,
) error {
	var manifestSQL, s3Location, region string
	var readLocations []string // the objects COPY reads, which the credentials are limited to
	if rs.config.loadByFolderPath {
		objectLocation, err := rs.Uploader.GetSampleLoadFileLocation(ctx, tableName)
		if err != nil {
			return fmt.Errorf("getting sample load file location: %w", err)
		}
		readLocations = []string{objectLocation}

		s3Location, region = warehouseutils.GetS3Location(objectLocation)
		if region == "" {
			region = "us-east-1"
		}
		s3Location = warehouseutils.GetLocationFolder(s3Location)
	} else {
		manifestSQL = "MANIFEST"

		manifestLocation, loadFileLocations, err := rs.generateManifest(ctx, tableName)
		if err != nil {
			return fmt.Errorf("generating manifest: %w", err)
		}
		readLocations = append([]string{manifestLocation}, loadFileLocations...)
		s3Location, region = warehouseutils.GetS3Location(manifestLocation)
		if region == "" {
			region = "us-east-1"
		}
	}

	scope, err := warehouseutils.NewS3ReadScope(readLocations...)
	if err != nil {
		return fmt.Errorf("scoping temporary s3 credentials: %w", err)
	}
	tempAccessKeyId, tempSecretAccessKey, token, err := warehouseutils.GetTemporaryS3Cred(&rs.Warehouse.Destination, scope)
	if err != nil {
		return fmt.Errorf("getting temporary s3 credentials: %w", err)
	}

	sortedColumnNames := warehouseutils.JoinWithFormatting(strKeys, func(_ int, name string) string {
		return warehouseutils.DoubleQuoteIdentifier(name)
	}, ",")

	var copyStmt string
	if rs.Uploader.GetLoadFileType() == warehouseutils.LoadFileTypeParquet {
		copyStmt = fmt.Sprintf(
			`COPY %s
			FROM %s
			ACCESS_KEY_ID '%s'
			SECRET_ACCESS_KEY '%s'
			SESSION_TOKEN '%s'
			%s FORMAT PARQUET;`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
			warehouseutils.SQLStringLiteralBackslash(s3Location),
			tempAccessKeyId,
			tempSecretAccessKey,
			token,
			manifestSQL,
		)
	} else {
		copyStmt = fmt.Sprintf(
			`COPY %s(%s)
			FROM %s
			CSV GZIP
			ACCESS_KEY_ID '%s'
			SECRET_ACCESS_KEY '%s'
			SESSION_TOKEN '%s'
			REGION %s
			DATEFORMAT 'auto'
			TIMEFORMAT 'auto'
			%s TRUNCATECOLUMNS EMPTYASNULL BLANKSASNULL FILLRECORD ACCEPTANYDATE TRIMBLANKS ACCEPTINVCHARS
			COMPUPDATE OFF
			STATUPDATE OFF;`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
			sortedColumnNames,
			warehouseutils.SQLStringLiteralBackslash(s3Location),
			tempAccessKeyId,
			tempSecretAccessKey,
			token,
			warehouseutils.SQLStringLiteralBackslash(region),
			manifestSQL,
		)
	}

	if _, err := sqlExecer.ExecContext(ctx, copyStmt); err != nil {
		return fmt.Errorf("running copy command: %w", normalizeError(err))
	}
	return nil
}

func (rs *Redshift) deleteFromLoadTable(
	ctx context.Context,
	txn *sqlmiddleware.Tx,
	tableName string,
	stagingTableName string,
	tableSchemaAfterUpload model.TableSchema,
) (sql.Result, error) {
	primaryKey := "id"
	if column, ok := primaryKeyMap[tableName]; ok {
		primaryKey = column
	}

	mainTableName := warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName)
	stagingTable := warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName)
	quotedPrimaryKey := warehouseutils.DoubleQuoteIdentifier(primaryKey)

	deleteStmt := fmt.Sprintf(
		`DELETE FROM %[1]s
			USING %[2]s _source
			WHERE _source.%[3]s = %[1]s.%[3]s`,
		mainTableName,
		stagingTable,
		quotedPrimaryKey,
	)
	if rs.config.dedupWindow {
		if _, ok := tableSchemaAfterUpload["received_at"]; ok {
			deleteStmt += fmt.Sprintf(
				` AND %[1]s.%[2]s > GETDATE() - INTERVAL '%[3]d HOUR'`,
				mainTableName,
				warehouseutils.DoubleQuoteIdentifier("received_at"),
				rs.config.dedupWindowInHours/time.Hour,
			)
		}
	}
	if tableName == warehouseutils.DiscardsTable {
		deleteStmt += fmt.Sprintf(
			` AND _source.%[1]s = %[3]s AND _source.%[2]s = %[4]s`,
			warehouseutils.DoubleQuoteIdentifier("table_name"),
			warehouseutils.DoubleQuoteIdentifier("column_name"),
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName, "table_name"),
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName, "column_name"),
		)
	}

	result, err := txn.ExecContext(ctx, deleteStmt)
	if err != nil {
		return nil, fmt.Errorf("deleting from main table for dedup: %w", normalizeError(err))
	}
	return result, nil
}

func (rs *Redshift) insertIntoLoadTable(
	ctx context.Context,
	txn *sqlmiddleware.Tx,
	tableName string,
	stagingTableName string,
	sortedColumnKeys []string,
) (sql.Result, error) {
	partitionKey := "id"
	if column, ok := partitionKeyMap[tableName]; ok {
		partitionKey = column
	}

	quotedColumnNames := warehouseutils.JoinQuotedIdentifiers(sortedColumnKeys, warehouseutils.DoubleQuoteIdentifier, ",")

	insertStmt := fmt.Sprintf(
		`INSERT INTO %[1]s (%[3]s)
			SELECT %[3]s
			FROM
			  (
				SELECT
				  *,
				  row_number() OVER (
					PARTITION BY %[4]s
					ORDER BY
					  %[5]s DESC
				  ) AS _rudder_staging_row_number
				FROM %[2]s
			  ) AS _
			WHERE _rudder_staging_row_number = 1;`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
		quotedColumnNames,
		warehouseutils.QuoteCommaSeparatedIdentifiers(partitionKey, warehouseutils.DoubleQuoteIdentifier),
		warehouseutils.DoubleQuoteIdentifier("received_at"),
	)

	result, err := txn.ExecContext(ctx, insertStmt)
	if err != nil {
		return nil, fmt.Errorf("inserting into main table: %w", err)
	}
	return result, nil
}

func (rs *Redshift) loadUserTables(ctx context.Context) map[string]error {
	var (
		err                  error
		query                string
		identifyStagingTable string
		txn                  *sqlmiddleware.Tx
		userColNames         []string
		firstValProps        []string
	)

	log := rs.logger.Withn(
		logger.NewStringField(logfield.SourceID, rs.Warehouse.Source.ID),
		logger.NewStringField(logfield.SourceType, rs.Warehouse.Source.SourceDefinition.Name),
		logger.NewStringField(logfield.DestinationID, rs.Warehouse.Destination.ID),
		logger.NewStringField(logfield.DestinationType, rs.Warehouse.Destination.DestinationDefinition.Name),
		logger.NewStringField(logfield.WorkspaceID, rs.Warehouse.WorkspaceID),
		logger.NewStringField(logfield.Namespace, rs.Namespace),
		logger.NewBoolField(logfield.ShouldMerge, !rs.config.skipComputingUserLatestTraits || rs.ShouldMerge(warehouseutils.UsersTable)),
		logger.NewStringField(logfield.TableName, warehouseutils.UsersTable),
	)
	log.Infon("started loading for identifies and users tables")

	_, identifyStagingTable, err = rs.loadTable(ctx,
		warehouseutils.IdentifiesTable,
		rs.Uploader.GetTableSchemaInUpload(warehouseutils.IdentifiesTable),
		rs.Uploader.GetTableSchemaInWarehouse(warehouseutils.IdentifiesTable),
		true,
	)
	if err != nil {
		return map[string]error{
			warehouseutils.IdentifiesTable: fmt.Errorf("loading identifies table: %w", err),
		}
	}

	if !rs.ShouldMerge(warehouseutils.IdentifiesTable) {
		identifyStagingTable, err = rs.createStagingTable(ctx, warehouseutils.IdentifiesTable)
		if err != nil {
			return map[string]error{
				warehouseutils.IdentifiesTable: fmt.Errorf("creating staging table: %w", err),
			}
		}
		cols := warehouseutils.GetColumnsFromTableSchema(rs.Uploader.GetTableSchemaInUpload(warehouseutils.IdentifiesTable))
		sort.Strings(cols)
		err = rs.copyIntoLoadTable(ctx, rs.DB, warehouseutils.IdentifiesTable, identifyStagingTable, cols)
		if err != nil {
			return map[string]error{
				warehouseutils.IdentifiesTable: fmt.Errorf("copying into load table: %w", err),
			}
		}
	}

	defer rs.dropStagingTables(ctx, []string{identifyStagingTable})

	if len(rs.Uploader.GetTableSchemaInUpload(warehouseutils.UsersTable)) == 0 {
		return map[string]error{
			warehouseutils.IdentifiesTable: nil,
		}
	}

	if rs.config.skipComputingUserLatestTraits {
		_, _, err := rs.loadTable(ctx,
			warehouseutils.UsersTable,
			rs.Uploader.GetTableSchemaInUpload(warehouseutils.UsersTable),
			rs.Uploader.GetTableSchemaInWarehouse(warehouseutils.UsersTable),
			false,
		)
		if err != nil {
			return map[string]error{
				warehouseutils.IdentifiesTable: nil,
				warehouseutils.UsersTable:      fmt.Errorf("loading users table: %w", err),
			}
		}
		return map[string]error{
			warehouseutils.IdentifiesTable: nil,
			warehouseutils.UsersTable:      nil,
		}
	}

	userColMap := rs.Uploader.GetTableSchemaInWarehouse(warehouseutils.UsersTable)
	for colName := range userColMap {
		// do not reference uuid in queries as it can be an autoincrement field set by segment compatible tables
		if colName == "id" || colName == "user_id" || colName == "uuid" {
			continue
		}
		userColNames = append(userColNames, colName)
		firstValProps = append(firstValProps, fmt.Sprintf(
			`FIRST_VALUE(%[1]s IGNORE NULLS) OVER (PARTITION BY %[2]s ORDER BY %[3]s DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS %[1]s`,
			warehouseutils.DoubleQuoteIdentifier(colName),
			warehouseutils.DoubleQuoteIdentifier("id"),
			warehouseutils.DoubleQuoteIdentifier("received_at"),
		))
	}
	quotedUserColNames := warehouseutils.JoinQuotedIdentifiers(userColNames, warehouseutils.DoubleQuoteIdentifier, ",")

	stagingTableName := warehouseutils.StagingTableName(provider, warehouseutils.UsersTable, tableNameLimit)

	query = fmt.Sprintf(
		`CREATE TABLE %[1]s AS (
		  SELECT DISTINCT *
		  FROM
			(
			  SELECT %[6]s, %[2]s
			  FROM
				(
				  (
					SELECT
					  %[6]s,
					  %[5]s
					FROM
					  %[3]s
					WHERE
					  %[6]s in (
						SELECT
						  DISTINCT(%[7]s)
						FROM
						  %[4]s
						WHERE
						  %[7]s IS NOT NULL
					  )
				  )
				  UNION
					(
					  SELECT %[7]s, %[5]s
					  FROM %[4]s
					  WHERE %[7]s IS NOT NULL
					)
				)
			)
		);`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
		strings.Join(firstValProps, ","),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, warehouseutils.UsersTable),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, identifyStagingTable),
		quotedUserColNames,
		warehouseutils.DoubleQuoteIdentifier("id"),
		warehouseutils.DoubleQuoteIdentifier("user_id"),
	)

	if txn, err = rs.DB.BeginTx(ctx, &sql.TxOptions{}); err != nil {
		return map[string]error{
			warehouseutils.IdentifiesTable: fmt.Errorf("beginning transaction: %w", err),
		}
	}

	if _, err = txn.ExecContext(ctx, query); err != nil {
		_ = txn.Rollback()

		log.Warnn("creating staging table for users", obskit.Error(err))
		return map[string]error{
			warehouseutils.IdentifiesTable: nil,
			warehouseutils.UsersTable:      fmt.Errorf("creating staging table for users: %w", err),
		}
	}
	defer rs.dropStagingTables(ctx, []string{stagingTableName})

	primaryKey := "id"
	query = fmt.Sprintf(`DELETE FROM %[1]s USING %[2]s _source
			WHERE _source.%[3]s = %[1]s.%[3]s;`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, warehouseutils.UsersTable),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
		warehouseutils.DoubleQuoteIdentifier(primaryKey),
	)

	if _, err = txn.ExecContext(ctx, query); err != nil {
		_ = txn.Rollback()

		log.Warnn("deleting from users table for dedup",
			logger.NewStringField(logfield.Query, query),
			obskit.Error(err),
		)
		return map[string]error{
			warehouseutils.UsersTable: fmt.Errorf("deleting from main table for dedup: %w", normalizeError(err)),
		}
	}

	query = fmt.Sprintf(
		`INSERT INTO %[1]s (%[3]s)
			SELECT %[3]s
			FROM %[2]s;`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, warehouseutils.UsersTable),
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName),
		warehouseutils.JoinQuotedIdentifiers(append([]string{"id"}, userColNames...), warehouseutils.DoubleQuoteIdentifier, ","),
	)

	log.Infon("inserting into users table", logger.NewStringField(logfield.Query, query))

	if _, err = txn.ExecContext(ctx, query); err != nil {
		_ = txn.Rollback()

		log.Warnn("failed inserting into users table", obskit.Error(err))

		return map[string]error{
			warehouseutils.IdentifiesTable: nil,
			warehouseutils.UsersTable:      fmt.Errorf("inserting into users table from staging table: %w", normalizeError(err)),
		}
	}

	if err = txn.Commit(); err != nil {
		_ = txn.Rollback()

		log.Warnn("committing transaction for user table", obskit.Error(err))

		return map[string]error{
			warehouseutils.IdentifiesTable: nil,
			warehouseutils.UsersTable:      fmt.Errorf("committing transaction: %w", err),
		}
	}

	log.Infon("completed loading for users and identifies tables")

	return map[string]error{
		warehouseutils.IdentifiesTable: nil,
		warehouseutils.UsersTable:      nil,
	}
}

func (rs *Redshift) connect(ctx context.Context) (*sqlmiddleware.DB, error) {
	var (
		err error
		db  *sql.DB
	)

	if rs.useIAMForAuth() {
		db, err = rs.connectUsingIAMRole()
	} else {
		db, err = rs.connectUsingPassword()
	}
	if err != nil {
		return nil, fmt.Errorf("connecting to redshift: %w", err)
	}

	_, err = db.ExecContext(ctx, `SET query_group to 'RudderStack'`)
	if err != nil {
		return nil, fmt.Errorf("redshift set query_group error : %v", err)
	}
	middleware := sqlmiddleware.New(
		db,
		sqlmiddleware.WithStats(rs.stats),
		sqlmiddleware.WithLogger(rs.logger),
		sqlmiddleware.WithKeyAndValues(
			logfield.SourceID, rs.Warehouse.Source.ID,
			logfield.SourceType, rs.Warehouse.Source.SourceDefinition.Name,
			logfield.DestinationID, rs.Warehouse.Destination.ID,
			logfield.DestinationType, rs.Warehouse.Destination.DestinationDefinition.Name,
			logfield.WorkspaceID, rs.Warehouse.WorkspaceID,
			logfield.Schema, rs.Namespace,
		),
		sqlmiddleware.WithSlowQueryThreshold(rs.config.slowQueryThreshold),
		sqlmiddleware.WithQueryTimeout(rs.connectTimeout),
		sqlmiddleware.WithSecretsRegex(copyCredentialsRegex),
	)
	return middleware, nil
}

func (rs *Redshift) useIAMForAuth() bool {
	return rs.Warehouse.GetBoolDestinationConfig(model.UseIAMForAuthSetting)
}

func (rs *Redshift) connectUsingIAMRole() (*sql.DB, error) {
	var (
		database          = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.DatabaseSetting)
		user              = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.UserSetting)
		iamRoleARNForAuth = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.IAMRoleARNForAuthSetting)
		clusterID         = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.ClusterIDSetting)
		useServerless     = rs.Warehouse.GetBoolDestinationConfig(model.UseServerlessSetting)
		workgroupName     = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.WorkgroupNameSetting)
		clusterRegion     = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.ClusterRegionSetting)
		timeout           = rs.connectTimeout
	)

	data := sqlconnectconfig.RedshiftData{
		Database:      database,
		Region:        clusterRegion,
		RoleARN:       iamRoleARNForAuth,
		ExternalID:    rs.Warehouse.WorkspaceID,
		RoleARNExpiry: time.Hour,
		Timeout:       timeout,
	}
	if useServerless {
		data.WorkgroupName = workgroupName
	} else {
		data.User = user
		data.ClusterIdentifier = clusterID
	}

	credentialsJSON, err := data.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("connectUsingIAMRole: marshalling redshift credentials: %w", err)
	}

	sqlConnectDB, err := sqlconnect.NewDB("redshift", credentialsJSON)
	if err != nil {
		return nil, fmt.Errorf("connectUsingIAMRole: creating redshift connection: %w", err)
	}
	return sqlConnectDB.SqlDB(), nil
}

func (rs *Redshift) connectUsingPassword() (*sql.DB, error) {
	var (
		host       = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.HostSetting)
		port       = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.PortSetting)
		database   = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.DatabaseSetting)
		user       = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.UserSetting)
		password   = rs.Warehouse.GetStringDestinationConfig(rs.conf, model.PasswordSetting)
		timeout    = rs.connectTimeout
		tunnelInfo = tunnelling.ExtractTunnelInfoFromDestinationConfig(rs.Warehouse.Destination.Config)
	)

	var (
		err error
		db  *sql.DB
	)

	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   fmt.Sprintf("%s:%s", host, port),
		Path:   database,
	}

	params := url.Values{}
	params.Add("sslmode", "require")

	if timeout > 0 && timeout < time.Second {
		return nil, fmt.Errorf("connectUsingPassword: invalid timeout value: %d", timeout)
	} else if timeout >= time.Second {
		params.Add("connect_timeout", fmt.Sprintf("%d", timeout/time.Second))
	}

	dsn.RawQuery = params.Encode()

	if tunnelInfo != nil {
		if db, err = tunnelling.Connect(dsn.String(), tunnelInfo.Config); err != nil {
			return nil, fmt.Errorf("connectUsingPassword: connecting to redshift through tunnel: %w", err)
		}
	} else {
		if db, err = sql.Open("postgres", dsn.String()); err != nil {
			return nil, fmt.Errorf("connectUsingPassword: connecting to redshift: %w", err)
		}
	}
	return db, nil
}

func (rs *Redshift) dropDanglingStagingTables(ctx context.Context) error {
	sqlStatement := `SELECT table_name
		FROM information_schema.tables
		WHERE table_schema = $1 AND table_name like $2;`
	rows, err := rs.DB.QueryContext(ctx,
		sqlStatement,
		rs.Namespace,
		fmt.Sprintf(`%s%%`, warehouseutils.StagingTablePrefix(provider)),
	)
	if err != nil {
		return fmt.Errorf("querying for dangling staging tables: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var stagingTableNames []string
	for rows.Next() {
		var tableName string
		err := rows.Scan(&tableName)
		if err != nil {
			return fmt.Errorf("querying for dangling staging tables: %w", err)
		}
		stagingTableNames = append(stagingTableNames, tableName)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterating for dangling staging tables: %w", err)
	}
	rs.logger.Infon("Dropping dangling staging tables",
		logger.NewStringField("stagingTableNames", strings.Join(stagingTableNames, ",")),
	)
	for _, stagingTableName := range stagingTableNames {
		_, err := rs.DB.ExecContext(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, stagingTableName)))
		if err != nil {
			return fmt.Errorf("dropping dangling staging table %q.%q: %w", rs.Namespace, stagingTableName, err)
		}
	}
	return nil
}

func (rs *Redshift) CreateSchema(ctx context.Context) (err error) {
	var schemaExists bool
	schemaExists, err = rs.schemaExists(ctx)
	if err != nil {
		rs.logger.Errorn("RS: Error checking if schema exists",
			logger.NewStringField(logfield.Namespace, rs.Namespace),
			obskit.Error(err),
		)
		return err
	}
	if schemaExists {
		rs.logger.Infon("RS: Skipping creating schema since it already exists",
			logger.NewStringField(logfield.Namespace, rs.Namespace),
		)
		return err
	}
	return rs.createSchema(ctx)
}

func (rs *Redshift) AlterColumn(ctx context.Context, tableName, columnName, columnType string) (model.AlterTableResponse, error) {
	var (
		query                string
		stagingColumnName    string
		stagingColumnType    string
		deprecatedColumnName string
		isDependent          bool
		tx                   *sqlmiddleware.Tx
		err                  error
	)

	// Begin a transaction
	if tx, err = rs.DB.BeginTx(ctx, &sql.TxOptions{}); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("begin transaction: %w", err)
	}

	defer func() {
		if err != nil {
			_ = tx.Rollback()
			return
		}
	}()

	qualifiedTable := warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName)

	// creating staging column
	stagingColumnType = getRSDataType(columnType)
	stagingColumnName = fmt.Sprintf(`%s-staging-%s`, columnName, misc.FastUUID().String())
	query = fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s;`,
		qualifiedTable,
		warehouseutils.DoubleQuoteIdentifier(stagingColumnName),
		stagingColumnType,
	)
	if _, err = tx.ExecContext(ctx, query); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("add staging column: %w", err)
	}

	// populating staging column
	query = fmt.Sprintf(
		`UPDATE %[1]s
			SET %[2]s = CAST (%[3]s AS %[4]s)
			WHERE %[3]s IS NOT NULL;`,
		qualifiedTable,
		warehouseutils.DoubleQuoteIdentifier(stagingColumnName),
		warehouseutils.DoubleQuoteIdentifier(columnName),
		stagingColumnType,
	)
	if _, err = tx.ExecContext(ctx, query); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("populate staging column: %w", err)
	}

	// renaming original column to deprecated column
	deprecatedColumnName = fmt.Sprintf(`%s-deprecated-%s`, columnName, misc.FastUUID().String())
	query = fmt.Sprintf(
		`ALTER TABLE %[1]s RENAME COLUMN %[2]s TO %[3]s;`,
		qualifiedTable,
		warehouseutils.DoubleQuoteIdentifier(columnName),
		warehouseutils.DoubleQuoteIdentifier(deprecatedColumnName),
	)
	if _, err = tx.ExecContext(ctx, query); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("rename original column: %w", err)
	}

	// renaming staging column to original column
	query = fmt.Sprintf(
		`ALTER TABLE %[1]s RENAME COLUMN %[2]s TO %[3]s;`,
		qualifiedTable,
		warehouseutils.DoubleQuoteIdentifier(stagingColumnName),
		warehouseutils.DoubleQuoteIdentifier(columnName),
	)
	if _, err = tx.ExecContext(ctx, query); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("rename staging column: %w", err)
	}

	// Commit the transaction
	if err = tx.Commit(); err != nil {
		return model.AlterTableResponse{}, fmt.Errorf("commit transaction: %w", err)
	}

	// dropping deprecated column
	// Since dropping the column can fail, we need to do it outside the transaction
	// Because if it will fail during the commit of the transaction
	// https://github.com/lib/pq/blob/d5affd5073b06f745459768de35356df2e5fd91d/conn.go#L600
	query = fmt.Sprintf(
		`ALTER TABLE %[1]s DROP COLUMN %[2]s;`,
		qualifiedTable,
		warehouseutils.DoubleQuoteIdentifier(deprecatedColumnName),
	)
	if _, err = rs.DB.ExecContext(ctx, query); err != nil {
		if pqError, ok := errors.AsType[*pq.Error](err); !ok || pqError.Code != "2BP01" {
			return model.AlterTableResponse{}, fmt.Errorf("drop deprecated column: %w", err)
		}

		isDependent = true
		err = nil
	}

	res := model.AlterTableResponse{
		IsDependent: isDependent,
		Query: fmt.Sprintf(`ALTER TABLE %[1]s DROP COLUMN %[2]s CASCADE;`,
			qualifiedTable,
			warehouseutils.DoubleQuoteIdentifier(deprecatedColumnName),
		),
	}

	return res, nil
}

// FetchSchema queries redshift and returns the schema associated with provided namespace
func (rs *Redshift) FetchSchema(ctx context.Context) (model.Schema, error) {
	schema := make(model.Schema)

	sqlStatement := `SELECT
		  table_name,
		  column_name,
		  data_type,
		  character_maximum_length
		FROM INFORMATION_SCHEMA.COLUMNS
		WHERE table_schema = $1 and table_name not like $2;`

	rows, err := rs.DB.QueryContext(
		ctx,
		sqlStatement,
		rs.Namespace,
		fmt.Sprintf(`%s%%`, warehouseutils.StagingTablePrefix(provider)),
	)
	if errors.Is(err, sql.ErrNoRows) {
		return schema, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fetching schema: %w", err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var tableName, columnName, columnType string
		var charLength sql.NullInt64

		if err := rows.Scan(&tableName, &columnName, &columnType, &charLength); err != nil {
			return nil, fmt.Errorf("scanning schema: %w", err)
		}

		if _, ok := schema[tableName]; !ok {
			schema[tableName] = make(model.TableSchema)
		}
		if datatype, ok := calculateDataType(columnType, charLength); ok {
			schema[tableName][columnName] = datatype
		} else {
			warehouseutils.WHCounterStat(rs.stats, warehouseutils.RudderMissingDatatype, &rs.Warehouse, warehouseutils.Tag{Name: "datatype", Value: columnType}).Count(1)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("fetching schema: %w", err)
	}

	return schema, nil
}

func calculateDataType(columnType string, charLength sql.NullInt64) (string, bool) {
	if datatype, ok := dataTypesMapToRudder[columnType]; ok {
		if datatype == "string" && charLength.Int64 > rudderStringLength {
			datatype = "text"
		}
		return datatype, true
	}
	return "", false
}

func (rs *Redshift) Setup(ctx context.Context, warehouse model.Warehouse, uploader warehouseutils.Uploader) (err error) {
	rs.Warehouse = warehouse
	rs.Namespace = warehouse.Namespace
	rs.Uploader = uploader

	rs.DB, err = rs.connect(ctx)
	return err
}

func (rs *Redshift) TestConnection(ctx context.Context, _ model.Warehouse) error {
	err := rs.DB.PingContext(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("connection timeout: %w", err)
	}
	if err != nil {
		return fmt.Errorf("pinging: %w", err)
	}

	return nil
}

func (rs *Redshift) Cleanup(ctx context.Context) {
	if rs.DB != nil {
		err := rs.dropDanglingStagingTables(ctx)
		if err != nil {
			rs.logger.Errorn("Error dropping dangling staging tables", obskit.Error(err))
		}
		_ = rs.DB.Close()
	}
}

func (*Redshift) IsEmpty(context.Context, model.Warehouse) (empty bool, err error) {
	return empty, err
}

func (rs *Redshift) LoadUserTables(ctx context.Context) map[string]error {
	return rs.loadUserTables(ctx)
}

func (rs *Redshift) LoadTable(ctx context.Context, tableName string) (*types.LoadTableStats, error) {
	loadTableStat, _, err := rs.loadTable(
		ctx,
		tableName,
		rs.Uploader.GetTableSchemaInUpload(tableName),
		rs.Uploader.GetTableSchemaInWarehouse(tableName),
		false,
	)
	return loadTableStat, err
}

func (*Redshift) LoadIdentityMergeRulesTable(context.Context) (err error) {
	return err
}

func (*Redshift) LoadIdentityMappingsTable(context.Context) (err error) {
	return err
}

func (*Redshift) DownloadIdentityRules(context.Context, *misc.GZipWriter) (err error) {
	return err
}

func (rs *Redshift) Connect(ctx context.Context, warehouse model.Warehouse) (client.Client, error) {
	rs.Warehouse = warehouse
	rs.Namespace = warehouse.Namespace
	db, err := rs.connect(ctx)
	if err != nil {
		return client.Client{}, err
	}

	return client.Client{Type: client.SQLClient, SQL: db.DB}, err
}

func (rs *Redshift) TestLoadTable(ctx context.Context, location, tableName string, _ map[string]any, format string) (err error) {
	scope, err := warehouseutils.NewS3ReadScope(location)
	if err != nil {
		return fmt.Errorf("scoping temporary s3 credentials: %w", err)
	}
	tempAccessKeyId, tempSecretAccessKey, token, err := warehouseutils.GetTemporaryS3Cred(&rs.Warehouse.Destination, scope)
	if err != nil {
		rs.logger.Errorn("RS: Failed to create temp credentials before copying",
			logger.NewStringField(logfield.TableName, tableName),
			obskit.Error(err),
		)
		return err
	}

	var s3Location, region string
	if rs.config.loadByFolderPath {
		s3Location, region = warehouseutils.GetS3Location(location)
		if region == "" {
			region = "us-east-1"
		}
		s3Location = warehouseutils.GetLocationFolder(s3Location)
	} else {
		s3Location, region = warehouseutils.GetS3Location(location)
		if region == "" {
			region = "us-east-1"
		}
	}

	var sqlStatement string
	if format == warehouseutils.LoadFileTypeParquet {
		// copy statement for parquet load files
		sqlStatement = fmt.Sprintf(`COPY %v FROM %s ACCESS_KEY_ID '%s' SECRET_ACCESS_KEY '%s' SESSION_TOKEN '%s' FORMAT PARQUET`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName),
			warehouseutils.SQLStringLiteralBackslash(s3Location),
			tempAccessKeyId,
			tempSecretAccessKey,
			token,
		)
	} else {
		// copy statement for csv load files
		sqlStatement = fmt.Sprintf(`COPY %v(%v) FROM %s CSV GZIP ACCESS_KEY_ID '%s' SECRET_ACCESS_KEY '%s' SESSION_TOKEN '%s' REGION %s  DATEFORMAT 'auto' TIMEFORMAT 'auto' TRUNCATECOLUMNS EMPTYASNULL BLANKSASNULL FILLRECORD ACCEPTANYDATE TRIMBLANKS ACCEPTINVCHARS COMPUPDATE OFF STATUPDATE OFF`,
			warehouseutils.QuoteQualifiedIdentifier(warehouseutils.DoubleQuoteIdentifier, rs.Namespace, tableName),
			fmt.Sprintf(`%s, %s`, warehouseutils.DoubleQuoteIdentifier("id"), warehouseutils.DoubleQuoteIdentifier("val")),
			warehouseutils.SQLStringLiteralBackslash(s3Location),
			tempAccessKeyId,
			tempSecretAccessKey,
			token,
			warehouseutils.SQLStringLiteralBackslash(region),
		)
	}
	sanitisedSQLStmt, regexErr := misc.ReplaceMultiRegex(sqlStatement, copyCredentialsRegex)
	if regexErr == nil {
		rs.logger.Infon("RS: Running COPY command for load test table",
			logger.NewStringField(logfield.TableName, tableName),
			logger.NewStringField(logfield.Query, sanitisedSQLStmt),
		)
	}

	_, err = rs.DB.ExecContext(ctx, sqlStatement)

	return normalizeError(err)
}

func (rs *Redshift) TestFetchSchema(ctx context.Context) error {
	_, err := rs.FetchSchema(ctx)
	return err
}

func (rs *Redshift) SetConnectionTimeout(timeout time.Duration) {
	rs.connectTimeout = timeout
}

func (rs *Redshift) ShouldMerge(tableName string) bool {
	if !rs.config.allowMerge {
		return false
	}
	if tableName == warehouseutils.UsersTable {
		// If we are here it's because skipComputingUserLatestTraits is true.
		// preferAppend doesn't apply to the users table, so we are just checking skipDedupDestinationIDs for
		// backwards compatibility.
		return !slices.Contains(rs.config.skipDedupDestinationIDs, rs.Warehouse.Destination.ID)
	}

	configKey := "Warehouse.redshift.appendOnlyTables." + rs.Warehouse.Destination.ID
	appendOnlyTables := rs.conf.GetStringSliceVar(nil, configKey)
	if slices.Contains(appendOnlyTables, tableName) {
		return false
	}

	// It's important to check the ability to append after skipDedup to make sure that if both
	// skipDedupDestinationIDs and skipComputingUserLatestTraits are set, we still merge.
	// see hyperverge user table use case for more details.
	if !rs.Uploader.CanAppend() {
		return true
	}
	return !rs.Warehouse.GetPreferAppendSetting() &&
		!slices.Contains(rs.config.skipDedupDestinationIDs, rs.Warehouse.Destination.ID)
}

func (*Redshift) ErrorMappings() []model.JobError {
	return errorsMappings
}

func normalizeError(err error) error {
	if pqErr, ok := errors.AsType[*pq.Error](err); ok {
		return fmt.Errorf("pq: message: %s, detail: %s",
			pqErr.Message,
			pqErr.Detail,
		)
	}
	return err
}
