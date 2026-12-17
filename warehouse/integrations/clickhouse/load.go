package clickhouse

import (
	"compress/gzip"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v5"

	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/utils/backoffvoid"
	"github.com/rudderlabs/rudder-server/utils/misc"
	sqlmw "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/types"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/logfield"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

var (
	errObjectStorageNotSupported = errors.New("objectStorage not supported for loading using S3 engine")
	errCSVColumnsMismatch        = errors.New("csv columns mismatch")
	errMissingS3Credentials      = errors.New("no object storage credentials for the s3 engine")
)

func (ch *Clickhouse) LoadTable(ctx context.Context, tableName string) (*types.LoadTableStats, error) {
	var (
		preLoadTableCount int64
		err               error
	)
	if !ch.config.disableLoadTableStats(ch.Warehouse.WorkspaceID) {
		preLoadTableCount, err = ch.totalCountIntable(ctx, tableName)
		if err != nil {
			return nil, fmt.Errorf("counting rows before load: %w", err)
		}
	}

	err = ch.loadTable(ctx, tableName, ch.Uploader.GetTableSchemaInUpload(tableName))
	if err != nil {
		return nil, fmt.Errorf("loading table: %w", err)
	}

	var postLoadTableCount int64
	if !ch.config.disableLoadTableStats(ch.Warehouse.WorkspaceID) {
		postLoadTableCount, err = ch.totalCountIntable(ctx, tableName)
		if err != nil {
			return nil, fmt.Errorf("counting rows after load: %w", err)
		}
	}

	return &types.LoadTableStats{
		RowsInserted: postLoadTableCount - preLoadTableCount,
	}, nil
}

func (ch *Clickhouse) totalCountIntable(ctx context.Context, tableName string) (int64, error) {
	var (
		total        int64
		err          error
		sqlStatement string
	)
	sqlStatement = fmt.Sprintf(`
		SELECT count(*) FROM %s;
	`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.ClickHouseQuoteIdentifier, ch.Namespace, tableName),
	)
	err = ch.DB.QueryRowContext(ctx, sqlStatement).Scan(&total)
	return total, err
}

func (ch *Clickhouse) LoadUserTables(ctx context.Context) (errorMap map[string]error) {
	errorMap = map[string]error{warehouseutils.IdentifiesTable: nil}
	err := ch.loadTable(ctx, warehouseutils.IdentifiesTable, ch.Uploader.GetTableSchemaInUpload(warehouseutils.IdentifiesTable))
	if err != nil {
		errorMap[warehouseutils.IdentifiesTable] = err
		return errorMap
	}

	if len(ch.Uploader.GetTableSchemaInUpload(warehouseutils.UsersTable)) == 0 {
		return errorMap
	}
	errorMap[warehouseutils.UsersTable] = nil
	err = ch.loadTable(ctx, warehouseutils.UsersTable, ch.Uploader.GetTableSchemaInUpload(warehouseutils.UsersTable))
	if err != nil {
		errorMap[warehouseutils.UsersTable] = err
		return errorMap
	}
	return errorMap
}

func (ch *Clickhouse) loadTable(ctx context.Context, tableName string, tableSchemaInUpload model.TableSchema) (err error) {
	if delay := ch.config.randomLoadDelay(ch.Warehouse.WorkspaceID); delay > 0 {
		if err = misc.SleepCtx(ctx, delay); err != nil {
			return err
		}
	}
	st := ch.newLoadStats(tableName)
	defer st.loadTableTime.RecordDuration()()

	if ch.UseS3CopyEngineForLoading() {
		return ch.loadByCopyCommand(ctx, tableName, tableSchemaInUpload)
	}
	return ch.loadByDownloadingLoadFiles(ctx, tableName, tableSchemaInUpload, st)
}

func (ch *Clickhouse) UseS3CopyEngineForLoading() bool {
	if !slices.Contains(ch.config.s3EngineEnabledWorkspaceIDs, ch.Warehouse.WorkspaceID) {
		return false
	}
	return ch.ObjectStorage == warehouseutils.S3 || ch.ObjectStorage == warehouseutils.MINIO
}

func (ch *Clickhouse) loadByCopyCommand(ctx context.Context, tableName string, tableSchemaInUpload model.TableSchema) error {
	log := ch.logger.Withn(
		logger.NewStringField(logfield.SourceID, ch.Warehouse.Source.ID),
		logger.NewStringField(logfield.SourceType, ch.Warehouse.Source.SourceDefinition.Name),
		logger.NewStringField(logfield.DestinationID, ch.Warehouse.Destination.ID),
		logger.NewStringField(logfield.DestinationType, ch.Warehouse.Destination.DestinationDefinition.Name),
		logger.NewStringField(logfield.WorkspaceID, ch.Warehouse.WorkspaceID),
		logger.NewStringField(logfield.Namespace, ch.Namespace),
		logger.NewStringField(logfield.TableName, tableName),
	)
	log.Infon("Starting load by copy command")

	strKeys := warehouseutils.GetColumnsFromTableSchema(tableSchemaInUpload)
	sort.Strings(strKeys)
	sortedColumnNames := warehouseutils.JoinQuotedIdentifiers(strKeys, warehouseutils.ClickHouseQuoteIdentifier, ",")
	sortedColumnNamesWithDataTypes := warehouseutils.JoinWithFormatting(strKeys, func(idx int, name string) string {
		return fmt.Sprintf(`%s %s`, warehouseutils.ClickHouseQuoteIdentifier(name), rudderDataTypesMapToClickHouse[tableSchemaInUpload[name]])
	}, ",")

	csvObjectLocation, err := ch.Uploader.GetSampleLoadFileLocation(ctx, tableName)
	if err != nil {
		return fmt.Errorf("getting sample load file location: %w", err)
	}
	loadFolderDir, _ := path.Split(csvObjectLocation)
	loadFolder := loadFolderDir + "*.csv.gz"

	accessKeyID, secretAccessKey, sessionToken, err := ch.credentials(csvObjectLocation)
	if err != nil {
		return fmt.Errorf("getting auth credentials: %w", err)
	}

	sqlStatement := copySQLStatement(
		ch.Namespace, tableName, sortedColumnNames,
		s3TableFunctionArgs(loadFolder, accessKeyID, secretAccessKey, sessionToken, sortedColumnNamesWithDataTypes),
		ch.config.s3CopySettings(ch.Warehouse.WorkspaceID),
	)
	_, err = ch.DB.ExecContext(ctx, sqlStatement)
	if err != nil {
		return fmt.Errorf("executing insert query: %w", err)
	}

	log.Infon("Completed load by copy command")
	return nil
}

// s3TableFunctionArgs returns the positional arguments the s3 table function
// reads a folder of gzipped CSV with. The session token sits between the secret
// and the format, and servers older than 24.1 do not know about it at all, so it
// is left out entirely when there is none: a destination with static keys sends
// exactly what it always sent.
func s3TableFunctionArgs(loadFolder, accessKeyID, secretAccessKey, sessionToken, columnTypes string) []string {
	args := []string{
		warehouseutils.SQLStringLiteralBackslash(loadFolder),
		warehouseutils.SQLStringLiteralBackslash(accessKeyID),
		warehouseutils.SQLStringLiteralBackslash(secretAccessKey),
	}
	if sessionToken != "" {
		args = append(args, warehouseutils.SQLStringLiteralBackslash(sessionToken))
	}
	return append(args,
		"'CSV'",
		warehouseutils.SQLStringLiteralBackslash(columnTypes),
		"'gz'",
	)
}

// copySQLStatement is the statement the copy engine runs. It is separate so the
// masking test can build the real thing rather than a copy of it that drifts.
func copySQLStatement(namespace, tableName, sortedColumnNames string, s3Args, extraSettings []string) string {
	settings := append([]string{
		"date_time_input_format = 'best_effort'",
		"input_format_csv_arrays_as_nested_csv = 1",
	}, extraSettings...)
	return fmt.Sprintf(`
		INSERT INTO %[1]s (
			%[2]s
		)
		SELECT
		  *
		FROM
		  s3(%[3]s)
			settings
				%[4]s;
		`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.ClickHouseQuoteIdentifier, namespace, tableName), // 1
		sortedColumnNames,                     // 2
		strings.Join(s3Args, ", "),            // 3
		strings.Join(settings, ",\n\t\t\t\t"), // 4
	)
}

func (ch *Clickhouse) loadByDownloadingLoadFiles(ctx context.Context, tableName string, tableSchemaInUpload model.TableSchema, st *loadStats) error {
	log := ch.logger.Withn(
		logger.NewStringField(logfield.SourceID, ch.Warehouse.Source.ID),
		logger.NewStringField(logfield.SourceType, ch.Warehouse.Source.SourceDefinition.Name),
		logger.NewStringField(logfield.DestinationID, ch.Warehouse.Destination.ID),
		logger.NewStringField(logfield.DestinationType, ch.Warehouse.Destination.DestinationDefinition.Name),
		logger.NewStringField(logfield.WorkspaceID, ch.Warehouse.WorkspaceID),
		logger.NewStringField(logfield.Namespace, ch.Namespace),
		logger.NewStringField(logfield.TableName, tableName),
	)
	log.Infon("Starting load by downloading load files")

	downloadStart := time.Now()
	fileNames, err := ch.LoadFileDownloader.Download(ctx, tableName)
	st.downloadLoadFilesTime.Since(downloadStart)
	if err != nil {
		return fmt.Errorf("downloading load files: %w", err)
	}
	defer func() {
		misc.RemoveFilePaths(fileNames...)
	}()

	if err := ch.loadTableFromFiles(ctx, log, tableName, tableSchemaInUpload, fileNames, st); err != nil {
		return fmt.Errorf("loading table from files: %w", err)
	}
	log.Infon("Completed load by downloading load files")
	return nil
}

// credentials returns the literals the s3 table function authenticates with.
// A session token comes back for aws, where they are always short-lived, and
// never for minio. readLocation is an object the statement reads: aws
// credentials only read the folder that holds it.
func (ch *Clickhouse) credentials(readLocation string) (accessKeyID, secretAccessKey, sessionToken string, err error) {
	switch ch.ObjectStorage {
	case warehouseutils.S3:
		// An aws destination need not hold keys at all: rudder storage, a role
		// and the shared copy user all authenticate through the SDK credential
		// chain, and the s3 table function cannot, because it takes literals.
		// So mint them, without asking which shape the destination is — the
		// same thing redshift, snowflake and deltalake do for their own copy
		// statements, and GetTemporaryS3Cred covers every shape including plain
		// static keys.
		scope, scopeErr := warehouseutils.NewS3ReadScope(readLocation)
		if scopeErr != nil {
			return "", "", "", fmt.Errorf("scoping temporary s3 credentials: %w", scopeErr)
		}
		accessKeyID, secretAccessKey, sessionToken, err = ch.TemporaryS3Cred(&ch.Warehouse.Destination, scope)
		if err != nil {
			return "", "", "", fmt.Errorf("getting temporary s3 credentials: %w", err)
		}
	case warehouseutils.MINIO:
		accessKeyID = ch.Warehouse.GetStringDestinationConfig(ch.conf, model.MinioAccessKeyIDSetting)
		secretAccessKey = ch.Warehouse.GetStringDestinationConfig(ch.conf, model.MinioSecretAccessKeySetting)
	default:
		return "", "", "", errObjectStorageNotSupported
	}
	// Empty keys would be interpolated into the statement as '' and come back
	// as an access error from the server, which says nothing about where the
	// keys were meant to come from.
	if accessKeyID == "" || secretAccessKey == "" {
		return "", "", "", errMissingS3Credentials
	}
	return accessKeyID, secretAccessKey, sessionToken, nil
}

func (ch *Clickhouse) TestLoadTable(ctx context.Context, _, tableName string, payloadMap map[string]any, _ string) error {
	// One pass over the map. Collecting keys and values separately means two
	// iterations, and Go randomises map order, so a value can end up paired with
	// the wrong column.
	columns := make([]string, 0, len(payloadMap))
	values := make([]any, 0, len(payloadMap))
	for column, value := range payloadMap {
		columns = append(columns, column)
		values = append(values, value)
	}

	sqlStatement := fmt.Sprintf(`INSERT INTO %s (%v) VALUES (%s)`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.ClickHouseQuoteIdentifier, ch.Namespace, tableName),
		warehouseutils.JoinQuotedIdentifiers(columns, warehouseutils.ClickHouseQuoteIdentifier, ","),
		generateArgumentString(len(columns)),
	)
	txn, err := ch.DB.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = txn.Rollback()
		}
	}()

	stmt, err := txn.PrepareContext(ctx, sqlStatement)
	if err != nil {
		return fmt.Errorf("preparing statement: %w", err)
	}
	defer func() {
		_ = stmt.Close()
	}()

	if _, err = stmt.ExecContext(ctx, values...); err != nil {
		return fmt.Errorf("executing statement: %w", err)
	}
	if err = txn.Commit(); err != nil {
		return fmt.Errorf("committing transaction: %w", err)
	}
	return nil
}

// loadTableFromFiles inserts every row of every load file into tableName, in
// blocks of commitEvery rows.
//
// The load files are read as one stream rather than one at a time: they are
// headerless CSV in separate gzip members, so concatenating them and running a
// single gzip reader over the lot yields one row sequence for the table. Blocks
// therefore span load files instead of ending early at each one, which is what
// keeps the number of inserts — and so the number of parts ClickHouse has to
// merge — proportional to the rows loaded rather than to the file count.
//
// ExecContext only appends to a client-side batch and the single wire write
// happens on commit, so commitEvery is what bounds how much of the upload is
// held in memory at once.
func (ch *Clickhouse) loadTableFromFiles(
	ctx context.Context,
	log logger.Logger,
	tableName string,
	tableSchemaInUpload model.TableSchema,
	fileNames []string,
	st *loadStats,
) error {
	if len(fileNames) == 0 {
		return nil
	}

	sortedColumnKeys := warehouseutils.SortColumnKeysFromColumnMap(tableSchemaInUpload)
	insertSQL := fmt.Sprintf(`INSERT INTO %s (%v) VALUES (%s)`,
		warehouseutils.QuoteQualifiedIdentifier(warehouseutils.ClickHouseQuoteIdentifier, ch.Namespace, tableName),
		warehouseutils.JoinQuotedIdentifiers(sortedColumnKeys, warehouseutils.ClickHouseQuoteIdentifier, ","),
		generateArgumentString(len(sortedColumnKeys)),
	)

	files := make([]*os.File, 0, len(fileNames))
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()

	readers := make([]io.Reader, 0, len(fileNames))
	for _, fileName := range fileNames {
		file, err := os.Open(fileName)
		if err != nil {
			return fmt.Errorf("opening load file %s: %w", fileName, err)
		}
		files = append(files, file)
		readers = append(readers, file)
	}

	gzipReader, err := gzip.NewReader(io.MultiReader(readers...))
	if err != nil {
		return fmt.Errorf("creating gzip reader: %w", err)
	}
	defer func() { _ = gzipReader.Close() }()

	var rows int
	csvReader := csv.NewReader(gzipReader)
	for {
		inserted, err := ch.insertBlock(ctx, insertSQL, csvReader, sortedColumnKeys, tableSchemaInUpload, st)
		if err != nil {
			return fmt.Errorf("inserting block after %d rows: %w", rows, err)
		}

		rows += inserted
		// A short block means insertBlock hit EOF, so the stream is done. Only a
		// row count that is an exact multiple of commitEvery costs one more call.
		if inserted < ch.config.commitEvery {
			break
		}
	}

	st.numRowsLoadFile.Count(rows)

	log.Debugn("Load files processed",
		logger.NewIntField("files", int64(len(fileNames))),
		logger.NewIntField("rows", int64(rows)),
	)
	return nil
}

// insertBlock reads up to commitEvery rows from csvReader and sends them as one
// batch — one transaction per block, not per row. It reports how many rows it
// sent, and zero means the stream is exhausted.
//
// A return below commitEvery means EOF was reached, which is how the caller
// knows to stop. When the row count is an exact multiple of commitEvery the
// caller makes one more call that reads EOF and sends nothing.
//
// "Transaction" is the driver's word, not ClickHouse's: BeginTx sends nothing
// and only health-checks the connection, Commit is batch.Send, and Rollback
// discards an unsent batch and closes the connection. Preparing a batch and
// sending it is the only thing the transaction is for. A block is therefore
// atomic only until it is sent, and a failure part-way through a load leaves
// the blocks before it already in the table.
func (ch *Clickhouse) insertBlock(
	ctx context.Context,
	insertSQL string,
	csvReader *csv.Reader,
	columnKeys []string,
	schema model.TableSchema,
	st *loadStats,
) (int, error) {
	readStart := time.Now()
	block, err := readBlock(csvReader, columnKeys, ch.config.commitEvery)
	if err != nil {
		return 0, err
	}
	st.blockReadTime.Since(readStart)
	if len(block) == 0 {
		return 0, nil
	}

	st.blocks.Increment()
	st.blockSize.Observe(float64(len(block)))

	// WithNotify fires only once a retry is actually going to follow — after the
	// permanent check and after the budget check — so this counts retries made,
	// not failures seen.
	if err := ch.withBlockRetries(ctx, func() error {
		return ch.sendBlock(ctx, insertSQL, block, columnKeys, schema, st)
	}, backoff.WithNotify(func(error, time.Duration) {
		st.blockRetries.Increment()
	})); err != nil {
		return 0, err
	}
	return len(block), nil
}

// withBlockRetries runs send under the retry policy for one block: a failure
// that came from the connection is repeated, anything the server rejected is
// not, and the whole thing is bounded by maxRetriesPerBlock. send always runs
// at least once.
//
// It is separate from insertBlock so the policy can be exercised without a
// server, and so a caller can override or extend the options — the later of two
// conflicting options wins, which is what lets a test collapse the delay.
func (ch *Clickhouse) withBlockRetries(ctx context.Context, send func() error, opts ...backoff.RetryOption) error {
	return backoffvoid.Retry(ctx, func() error {
		err := send()
		if err == nil {
			return nil
		}
		if !isRetryableSendError(err) {
			return backoff.Permanent(err)
		}
		return err
	}, append([]backoff.RetryOption{
		backoff.WithBackOff(backoff.NewConstantBackOff(time.Second)),
		backoff.WithMaxElapsedTime(0),
		backoff.WithMaxTries(uint(ch.config.maxRetriesPerBlock) + 1),
	}, opts...)...)
}

// readBlock reads up to size rows off csvReader.
//
// The rows are held rather than bound and sent as they are read, because the
// reader has already moved past them: a send that has to be repeated has to
// repeat these rows, not pull the next ones. Retrying without this would skip a
// block's worth of data and report success. The cost is the block's raw text
// staying in memory until it lands, which makes commitEvery a memory knob on
// top of a batching one.
func readBlock(csvReader *csv.Reader, columnKeys []string, size int) ([][]string, error) {
	block := make([][]string, 0, size)
	for len(block) < size {
		record, err := csvReader.Read()
		if errors.Is(err, io.EOF) {
			return block, nil
		}
		if err != nil {
			return nil, fmt.Errorf("reading csv: %w", err)
		}
		if len(columnKeys) != len(record) {
			return nil, fmt.Errorf("%w: columns in row: %d, columns in upload schema: %d",
				errCSVColumnsMismatch, len(record), len(columnKeys),
			)
		}
		block = append(block, record)
	}
	return block, nil
}

// sendBlock binds every row and commits the batch. Binding happens here rather
// than in readBlock so a retry rebinds from the raw text, which keeps the held
// block as small as it can be.
// The three phases are timed apart on purpose. Each is bounded by something
// different — prepare is a round trip, binding is client CPU, and the commit is
// the one wire write a block makes — and only their ratio says where a slow load
// is actually spending its time. Timed together they cannot tell a saturated
// server from a saturated loader, which is the question worth asking before
// adding any concurrency.
func (ch *Clickhouse) sendBlock(
	ctx context.Context,
	insertSQL string,
	block [][]string,
	columnKeys []string,
	schema model.TableSchema,
	st *loadStats,
) error {
	var boundAt time.Time

	err := ch.DB.WithTx(ctx, func(txCtx context.Context, txn *sqlmw.Tx) error {
		// A *sql.Stmt belongs to its transaction, and sending a batch is what
		// ends one, so every block prepares the same SQL again on a fresh
		// transaction.
		//
		// txCtx rather than ctx: the driver captures this context on the batch,
		// and it is the only one batch.Send can observe. Whatever deadline it
		// carries is what bounds the write.
		prepareStart := time.Now()
		stmt, err := txn.PrepareContext(txCtx, insertSQL)
		if err != nil {
			return fmt.Errorf("preparing statement %s: %w", insertSQL, err)
		}
		st.blockPrepareTime.Since(prepareStart)
		defer func() { _ = stmt.Close() }()

		bindStart := time.Now()
		for _, record := range block {
			values := make([]any, 0, len(record))
			for index, value := range record {
				values = append(values, ch.bindValue(value, schema[columnKeys[index]]))
			}
			// Client-side only: ExecContext appends to the batch and sends
			// nothing, which is why this is counted as binding rather than as
			// part of the write.
			if _, err := stmt.ExecContext(txCtx, values...); err != nil {
				return fmt.Errorf("executing statement: %w", err)
			}
		}
		st.blockBindTime.Since(bindStart)
		boundAt = time.Now()
		return nil
	})
	if err != nil {
		return err
	}
	// WithTx commits once fn returns, and the driver's Commit is batch.Send. The
	// interval from the last bind to here is therefore the wire write and
	// nothing else.
	st.commitTime.Since(boundAt)
	return nil
}

// isRetryableSendError reports whether a failed block send is worth repeating.
//
// Only connection-level failures are: the pool can hand over a socket the
// server closed while it sat idle, and the first write on it fails. Inside a
// transaction database/sql cannot swap that connection out itself, so the error
// reaches us as driver.ErrBadConn. Anything the server actually rejected is
// deterministic and would fail the same way again.
func isRetryableSendError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	_, ok := errors.AsType[*net.OpError](err)
	return ok
}
