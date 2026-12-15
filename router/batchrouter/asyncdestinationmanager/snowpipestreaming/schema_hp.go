package snowpipestreaming

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// errTableNotFound is returned by a [warehouseSession] when the table (or its schema) doesn't exist.
var errTableNotFound = errors.New("table not found")

// warehouseSession runs the SQL the high-performance path needs: reading columns, and creating schemas, tables and
// columns. Only [warehouseSession.InformationSchemaColumns] needs a running warehouse, so the customer's warehouse is
// resumed only for namespaces too large for SHOW COLUMNS IN SCHEMA. Its methods may be called concurrently, for
// different tables.
type warehouseSession interface {
	// Columns returns the columns of a table, or [errTableNotFound].
	Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error)
	// NamespaceColumns returns the columns of every table in the namespace, with SHOW COLUMNS IN SCHEMA, which needs no
	// warehouse. truncated is set when it hit Snowflake's limit of rows per SHOW, so some columns may be missing.
	NamespaceColumns(ctx context.Context) (tables map[string]whutils.ModelTableSchema, truncated bool, err error)
	// InformationSchemaColumns returns the columns of every table in the namespace from INFORMATION_SCHEMA.COLUMNS,
	// which has no row limit but needs a running warehouse: the one of the destination's config.
	InformationSchemaColumns(ctx context.Context) (map[string]whutils.ModelTableSchema, error)
	CreateSchema(ctx context.Context) error
	CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error
	AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error
	Close(ctx context.Context)
}

// sqlWarehouseSession is a [warehouseSession] backed by the Snowflake warehouse integration.
// It connects on first use, so uploads whose schemas are all cached never connect.
type sqlWarehouseSession struct {
	database  string
	namespace string
	connect   func(ctx context.Context) (*snowflake.Snowflake, error)

	mu  sync.Mutex // tables are prepared in parallel: the first of them connects
	mgr *snowflake.Snowflake
}

func (s *sqlWarehouseSession) manager(ctx context.Context) (*snowflake.Snowflake, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mgr != nil {
		return s.mgr, nil
	}
	mgr, err := s.connect(ctx)
	if err != nil {
		if isConnectionRejected(err) {
			// The credentials, role, database or warehouse are refused: retrying can't help, so, as on the classic path,
			// the batch is aborted.
			return nil, fmt.Errorf("connecting to snowflake: %w: %w", errAbort, err)
		}
		return nil, fmt.Errorf("connecting to snowflake: %w", err)
	}
	s.mgr = mgr
	return mgr, nil
}

// permanentSQLStateClasses are the SQLSTATE classes of statements Snowflake refuses for a reason a retry can't fix:
// syntax errors and access rule violations (42: a missing privilege, an invalid identifier, an object that doesn't
// exist or isn't granted), data exceptions (22) and unsupported features (0A, e.g. an unsupported type).
var permanentSQLStateClasses = []string{"42", "22", "0A"}

// isPermanentSQLError reports whether a statement failed for a reason a retry can't fix: the connection was refused
// (see [isConnectionRejected]) or Snowflake refused the statement itself. Anything else, e.g. a timeout, a reset
// connection, a cancelled statement or a warehouse hiccup, may pass on a retry.
func isPermanentSQLError(err error) bool {
	if isConnectionRejected(err) {
		return true
	}
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	if !ok {
		return false
	}
	return slices.ContainsFunc(permanentSQLStateClasses, func(class string) bool { return strings.HasPrefix(sfErr.SQLState, class) })
}

// abortIfPermanent marks a failed statement's error to abort the table's jobs, if a retry can't fix it. Other errors
// fail the jobs for a retry; the batch router's retry limit still aborts them if the error never clears.
func abortIfPermanent(err error) error {
	if errors.Is(err, errAbort) || !isPermanentSQLError(err) {
		return err
	}
	return fmt.Errorf("%w, %w", errAbort, err)
}

// isConnectionRejected reports whether Snowflake refused the connection itself, e.g. for a role, database or warehouse
// that doesn't exist or isn't granted, rather than failing for a reason a retry could fix.
func isConnectionRejected(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	if !ok {
		return false
	}
	return sfErr.SQLState == gosnowflake.SQLStateConnectionRejected ||
		sfErr.Number == gosnowflake.ErrRoleNotExist ||
		sfErr.Number == gosnowflake.ErrObjectNotExistOrAuthorized
}

// Columns reads the table's columns with SHOW COLUMNS, which, unlike INFORMATION_SCHEMA, doesn't need a warehouse.
// It reads one table at a time, so Snowflake's cap of 10,000 rows per SHOW never applies in practice.
func (s *sqlWarehouseSession) Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error) {
	sf, err := s.manager(ctx)
	if err != nil {
		return nil, err
	}
	query := `SHOW COLUMNS IN TABLE ` + whutils.QuoteQualifiedIdentifier(whutils.DoubleQuoteIdentifier, s.database, s.namespace, table)
	rows, err := sf.DB.QueryContext(ctx, query)
	if err != nil {
		if isObjectNotFound(err) {
			return nil, errTableNotFound
		}
		return nil, fmt.Errorf("showing columns of %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	return scanShowColumns(rows)
}

// showColumnsLimit is the most rows a SHOW command returns: rows beyond it are silently left out, and SHOW COLUMNS
// can't be paginated. See https://docs.snowflake.com/en/sql-reference/sql/show-columns#usage-notes.
const showColumnsLimit = 10_000

// NamespaceColumns reads every table's columns at once. A namespace that doesn't exist yet has no tables.
func (s *sqlWarehouseSession) NamespaceColumns(ctx context.Context) (map[string]whutils.ModelTableSchema, bool, error) {
	sf, err := s.manager(ctx)
	if err != nil {
		return nil, false, err
	}
	query := `SHOW COLUMNS IN SCHEMA ` + whutils.QuoteQualifiedIdentifier(whutils.DoubleQuoteIdentifier, s.database, s.namespace)
	rows, err := sf.DB.QueryContext(ctx, query)
	if err != nil {
		if isObjectNotFound(err) {
			return map[string]whutils.ModelTableSchema{}, false, nil
		}
		return nil, false, fmt.Errorf("showing columns of namespace %s: %w", s.namespace, err)
	}
	defer func() { _ = rows.Close() }()
	tables, count, err := scanShowColumnsByTable(rows)
	if err != nil {
		return nil, false, err
	}
	return tables, count >= showColumnsLimit, nil
}

// InformationSchemaColumns reads every table's columns in one query, however many there are. The namespace is matched
// exactly, as SHOW COLUMNS IN SCHEMA matches it quoted, so both read the same tables. A namespace that doesn't exist
// has no rows, so no tables.
func (s *sqlWarehouseSession) InformationSchemaColumns(ctx context.Context) (map[string]whutils.ModelTableSchema, error) {
	sf, err := s.manager(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := sf.DB.QueryContext(ctx, informationSchemaColumnsQuery(s.database), s.namespace)
	if err != nil {
		return nil, fmt.Errorf("querying information schema columns of namespace %s: %w", s.namespace, err)
	}
	defer func() { _ = rows.Close() }()
	return scanInformationSchemaColumns(rows)
}

// informationSchemaColumnsQuery selects the columns of a namespace, bound as its only parameter, from the database's
// INFORMATION_SCHEMA. The database is quoted as in the SHOW COLUMNS queries.
func informationSchemaColumnsQuery(database string) string {
	return `SELECT table_name, column_name, data_type, numeric_scale FROM ` +
		whutils.DoubleQuoteIdentifier(database) + `.INFORMATION_SCHEMA.COLUMNS WHERE table_schema = ?`
}

func (s *sqlWarehouseSession) CreateSchema(ctx context.Context) error {
	mgr, err := s.manager(ctx)
	if err != nil {
		return err
	}
	return mgr.CreateSchema(ctx)
}

func (s *sqlWarehouseSession) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	mgr, err := s.manager(ctx)
	if err != nil {
		return err
	}
	return mgr.CreateTable(ctx, table, schema)
}

func (s *sqlWarehouseSession) AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error {
	mgr, err := s.manager(ctx)
	if err != nil {
		return err
	}
	return mgr.AddColumns(ctx, table, columns)
}

func (s *sqlWarehouseSession) Close(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mgr != nil {
		s.mgr.Cleanup(ctx)
		s.mgr = nil
	}
}

// sqlRows is the part of [sql.Rows] that [scanShowColumns] reads.
type sqlRows interface {
	Columns() ([]string, error)
	Next() bool
	Scan(dest ...any) error
	Err() error
}

// unsupportedDataTypePrefix marks columns whose Snowflake type has no data type of ours.
const unsupportedDataTypePrefix = "unsupported:"

// scanShowColumns reads the column_name and data_type of every row of a SHOW COLUMNS result for one table.
func scanShowColumns(rows sqlRows) (whutils.ModelTableSchema, error) {
	tables, _, err := scanShowColumnsByTable(rows)
	if err != nil {
		return nil, err
	}
	schema := make(whutils.ModelTableSchema)
	for _, columns := range tables {
		maps.Copy(schema, columns)
	}
	return schema, nil
}

// scanShowColumnsByTable reads the table_name, column_name and data_type of every row of a SHOW COLUMNS result, and
// returns the rows read. The result has many columns whose order isn't guaranteed, so they are matched by name.
func scanShowColumnsByTable(rows sqlRows) (map[string]whutils.ModelTableSchema, int, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, 0, fmt.Errorf("reading show columns result: %w", err)
	}
	tableIdx, nameIdx, typeIdx := -1, -1, -1
	for i, c := range cols {
		switch strings.ToLower(c) {
		case "table_name":
			tableIdx = i
		case "column_name":
			nameIdx = i
		case "data_type":
			typeIdx = i
		}
	}
	if nameIdx < 0 || typeIdx < 0 {
		return nil, 0, fmt.Errorf("reading show columns result: missing column_name or data_type in %v", cols)
	}

	tables := make(map[string]whutils.ModelTableSchema)
	count := 0
	values := make([]sql.NullString, len(cols))
	dest := make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, 0, fmt.Errorf("scanning show columns result: %w", err)
		}
		count++
		table := ""
		if tableIdx >= 0 {
			table = values[tableIdx].String
		}
		if tables[table] == nil {
			tables[table] = make(whutils.ModelTableSchema)
		}
		schema := tables[table]
		dataType, ok := normaliseShowColumnsType(values[typeIdx].String)
		if !ok {
			// A type we can't map (e.g. GEOGRAPHY) is still a column: forgetting it would make every batch try to add it
			// again. Values sent to it fail type conversion and go to the discards table.
			dataType = unsupportedDataTypePrefix + values[typeIdx].String
		}
		schema[values[nameIdx].String] = dataType
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("reading show columns result: %w", err)
	}
	return tables, count, nil
}

// scanInformationSchemaColumns reads the table_name, column_name, data_type and numeric_scale, in that order, of every
// row of an INFORMATION_SCHEMA.COLUMNS query, and maps the types as [scanShowColumnsByTable] does.
func scanInformationSchemaColumns(rows sqlRows) (map[string]whutils.ModelTableSchema, error) {
	tables := make(map[string]whutils.ModelTableSchema)
	for rows.Next() {
		var (
			table, column, dataType string
			scale                   sql.NullInt64 // NULL for types other than numbers
		)
		if err := rows.Scan(&table, &column, &dataType, &scale); err != nil {
			return nil, fmt.Errorf("scanning information schema columns: %w", err)
		}
		if tables[table] == nil {
			tables[table] = make(whutils.ModelTableSchema)
		}
		tables[table][column] = normaliseInformationSchemaType(dataType, scale.Int64)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading information schema columns: %w", err)
	}
	return tables, nil
}

// normaliseInformationSchemaType converts the data_type and numeric_scale of INFORMATION_SCHEMA.COLUMNS, such as NUMBER
// and 0, to our data type. A type we can't map is still a column, marked as in [scanShowColumnsByTable].
func normaliseInformationSchemaType(dataType string, scale int64) string {
	if columnType, ok := columnDataType(dataType, scale); ok {
		return columnType
	}
	return unsupportedDataTypePrefix + dataType
}

// normaliseShowColumnsType converts the data_type of SHOW COLUMNS, a JSON object such as
// {"type":"FIXED","precision":38,"scale":0,"nullable":true}, to our data type.
func normaliseShowColumnsType(dataType string) (string, bool) {
	var parsed struct {
		Type  string `json:"type"`
		Scale int64  `json:"scale"`
	}
	if err := jsonrs.Unmarshal([]byte(dataType), &parsed); err != nil {
		return "", false
	}
	return columnDataType(parsed.Type, parsed.Scale)
}

// columnDataType converts a Snowflake type, as SHOW COLUMNS or INFORMATION_SCHEMA.COLUMNS names it, to our data type
// with the shared Snowflake type map. SHOW COLUMNS reports type families (FIXED for every fixed-point number), and both
// report OBJECT and ARRAY for semi-structured columns, which that map doesn't know: they are mapped here rather than in
// that map, which the warehouse integration also uses.
func columnDataType(columnType string, scale int64) (string, bool) {
	columnType = strings.ToUpper(columnType)
	switch columnType {
	case "FIXED":
		columnType = "NUMBER"
	case "OBJECT", "ARRAY":
		columnType = "VARIANT"
	}
	return snowflake.CalculateDataType(columnType, scale)
}

// sqlCodeObjectDoesNotExist is Snowflake's SQL error 002003: the object doesn't exist, or isn't visible to the role.
// gosnowflake has no constant for it: its ErrObjectNotExistOrAuthorized (390201) is a different, authentication error.
const sqlCodeObjectDoesNotExist = 2003

// isObjectNotFound reports whether Snowflake says that an object doesn't exist, or isn't visible to the role.
func isObjectNotFound(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	return ok && sfErr.Number == sqlCodeObjectDoesNotExist
}

// hpSchemas caches table schemas per namespace and table, and keeps them complete for the columns of each batch.
// Tables are prepared in parallel, so the cache is locked.
type hpSchemas struct {
	mu         sync.Mutex
	cache      map[string]cachedSchema // by namespace + "." + table; a manager serves one database, as batchrouter rebuilds it on config changes
	namespaces map[string]time.Time    // when each namespace was last read as a whole
}

func (s *hpSchemas) get(key string) (cachedSchema, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cached, ok := s.cache[key]
	return cached, ok
}

func (s *hpSchemas) set(key string, cached cachedSchema) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cache[key] = cached
}

func (s *hpSchemas) forget(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.cache, key)
}

// replaceNamespace replaces every cached table of the namespace with the given ones, read at the given time.
func (s *hpSchemas) replaceNamespace(namespace string, tables map[string]whutils.ModelTableSchema, readAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := namespace + "."
	maps.DeleteFunc(s.cache, func(key string, _ cachedSchema) bool { return strings.HasPrefix(key, prefix) })
	for table, schema := range tables {
		s.cache[schemaKey(namespace, table)] = cachedSchema{schema: schema, fetchedAt: readAt}
	}
}

func schemaKey(namespace, table string) string { return namespace + "." + table }

// forgetTableSchema forgets a table's cached schema when its channel says the table may have been dropped or replaced
// outside RudderStack (e.g. CREATE OR REPLACE TABLE with fewer columns): trusting the old schema would make Snowflake
// drop the fields of missing columns silently. The namespace's read time is kept, which doesn't stop the re-read:
// [ManagerV2.ensureSchema] reads a table with no cached schema on its own, so the next upload reads its columns again.
func (m *ManagerV2) forgetTableSchema(namespace, table string) {
	m.schemas.forget(schemaKey(namespace, table))
}

// ensureSchema returns a schema of the table holding every column of eventSchema.
//
// The high-performance architecture silently drops fields with no matching column, so a stale schema means silent
// data loss. The schema is therefore read again whenever the batch has a column the cache doesn't know, and at least
// every schemaCacheTTL to notice columns dropped or changed outside RudderStack. Missing tables and columns are
// created, and if a column is still missing after that, the batch is not sent.
func (m *ManagerV2) ensureSchema(ctx context.Context, session warehouseSession, namespace, table string, eventSchema whutils.ModelTableSchema) (whutils.ModelTableSchema, error) {
	key := schemaKey(namespace, table)
	// Built only when logging: tables whose schema is cached, nearly all of them, log nothing.
	log := func() logger.Logger {
		return m.logger.Withn(logger.NewStringField("table", table), logger.NewStringField("namespace", namespace))
	}

	cached, isCached := m.schemas.get(key)
	expired := isCached && m.now().Sub(cached.fetchedAt) > m.config.schemaCacheTTL.Load()
	if isCached && !expired && len(findNewColumns(eventSchema, cached.schema)) == 0 {
		return cached.schema, nil
	}

	trigger := "cold"
	switch {
	case expired:
		trigger = "ttl"
	case isCached:
		trigger = "unknown_column"
	}
	m.stats.schemaCacheRefresh(trigger).Increment()
	m.schemas.forget(key)

	schema, err := session.Columns(ctx, table)
	switch {
	case errors.Is(err, errTableNotFound):
		log().Infon("Table not found, creating it")
		if err := m.createTable(ctx, session, table, eventSchema); err != nil {
			return nil, err
		}
		// Read back rather than assumed to be eventSchema: CREATE TABLE IF NOT EXISTS keeps a table another pod created
		// first, with its own columns, and types don't all read back as created (e.g. json is varchar in Iceberg
		// tables, so it reads back as string, which changes how values are prepared; bigint reads back as int).
		if schema, err = session.Columns(ctx, table); err != nil {
			return nil, fmt.Errorf("reading columns after creating table %s: %w", table, err)
		}
	case err != nil:
		return nil, fmt.Errorf("reading columns of %s: %w", table, err)
	}

	if newColumns := findNewColumns(eventSchema, schema); len(newColumns) > 0 {
		log().Infon("Adding columns", logger.NewIntField("count", int64(len(newColumns))))
		addErr := session.AddColumns(ctx, table, newColumns)
		if schema, err = session.Columns(ctx, table); err != nil {
			return nil, fmt.Errorf("reading columns after adding them to %s: %w", table, err)
		}
		// Another pod may have added the same columns at the same time: what matters is that they exist now.
		if addErr != nil && len(findNewColumns(eventSchema, schema)) > 0 {
			return nil, fmt.Errorf("adding columns to %s: %w", table, abortIfPermanent(addErr))
		}
	}

	if missing := findNewColumns(eventSchema, schema); len(missing) > 0 {
		// Not logged here: the caller logs the error once, and the metric is what alerting watches.
		m.stats.schemaCacheMissOnSend.Count(len(missing))
		return nil, fmt.Errorf("columns of %s still missing after adding them, not sending the batch: %d, e.g. %s", table, len(missing), missing[0].Name)
	}
	m.schemas.set(key, cachedSchema{schema: schema, fetchedAt: m.now()})
	return schema, nil
}

// readNamespace fills the cache with every table of the namespace in one read, when the namespace was never read or
// its last read is older than schemaCacheTTL. SHOW COLUMNS needs no warehouse but returns at most 10,000 rows, with no
// pagination. A truncated result is replaced by one INFORMATION_SCHEMA.COLUMNS query for the whole namespace, which
// resumes the warehouse; if that fails, by one SHOW COLUMNS IN TABLE per table of the batch, prepareConcurrency at a
// time. Tables it can't read are left to [ManagerV2.ensureSchema], which reads (or creates) them on its own.
func (m *ManagerV2) readNamespace(ctx context.Context, session warehouseSession, namespace string, tables []string) {
	if read, ok := m.schemas.namespaces[namespace]; ok && m.now().Sub(read) <= m.config.schemaCacheTTL.Load() {
		return
	}
	m.schemas.namespaces[namespace] = m.now() // also on failure: one attempt per TTL, not one per table
	log := m.logger.Withn(logger.NewStringField("namespace", namespace))

	source := "namespace_show_columns"
	read, truncated, err := session.NamespaceColumns(ctx)
	if err != nil {
		log.Warnn("Failed to read the namespace's columns, reading tables one at a time", obskit.Error(err))
		m.stats.schemaCacheRefresh("namespace_failed").Increment()
		return
	}
	if truncated {
		log.Infon("SHOW COLUMNS reached its row limit, reading the namespace from INFORMATION_SCHEMA instead",
			logger.NewIntField("limit", showColumnsLimit))
		source = "namespace_information_schema"
		if read, err = session.InformationSchemaColumns(ctx); err != nil {
			log.Warnn("Failed to read the namespace's columns from INFORMATION_SCHEMA, reading the batch's tables one at a time instead",
				logger.NewIntField("tables", int64(len(tables))), obskit.Error(err))
			source = "namespace_per_table"
			read = m.readTables(ctx, session, tables)
		}
	}
	m.stats.schemaCacheRefresh(source).Increment()
	m.schemas.replaceNamespace(namespace, read, m.now())
	log.Infon("Read the namespace's columns", logger.NewIntField("tables", int64(len(read))), logger.NewStringField("source", source))
}

// readTables reads the given tables' columns, prepareConcurrency at a time. Tables that don't exist, or can't be read,
// are left out.
func (m *ManagerV2) readTables(ctx context.Context, session warehouseSession, tables []string) map[string]whutils.ModelTableSchema {
	var (
		mu   sync.Mutex
		read = make(map[string]whutils.ModelTableSchema, len(tables))
		g    errgroup.Group
	)
	g.SetLimit(m.config.prepareConcurrency.Load())
	for _, table := range tables {
		g.Go(func() error {
			schema, err := session.Columns(ctx, table)
			if err != nil {
				if !errors.Is(err, errTableNotFound) {
					m.logger.Warnn("Failed to read a table's columns", logger.NewStringField("table", table), obskit.Error(err))
				}
				return nil
			}
			mu.Lock()
			read[table] = schema
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: tables not read are read again by ensureSchema
	return read
}

// createTable creates the table, and its schema if that is missing too.
func (m *ManagerV2) createTable(ctx context.Context, session warehouseSession, table string, eventSchema whutils.ModelTableSchema) error {
	if err := session.CreateTable(ctx, table, eventSchema); err != nil {
		m.logger.Infon("Creating table failed, creating schema first",
			logger.NewStringField("table", table),
			obskit.Error(err),
		)
		if err := session.CreateSchema(ctx); err != nil {
			return fmt.Errorf("creating schema: %w", abortIfPermanent(err))
		}
		if err := session.CreateTable(ctx, table, eventSchema); err != nil {
			return fmt.Errorf("creating table %s: %w", table, abortIfPermanent(err))
		}
	}
	return nil
}

// cachedSchema is a table schema read from Snowflake.
type cachedSchema struct {
	schema    whutils.ModelTableSchema
	fetchedAt time.Time
}
