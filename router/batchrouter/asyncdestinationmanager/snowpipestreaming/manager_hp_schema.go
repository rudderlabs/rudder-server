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

var errTableNotFound = errors.New("table not found")

// None of these queries resume the customer's warehouse. Safe for concurrent use on different tables.
type warehouseSession interface {
	Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error)
	// truncated is set when SHOW hit its row limit.
	NamespaceColumns(ctx context.Context) (tables map[string]whutils.ModelTableSchema, truncated bool, err error)
	CreateSchema(ctx context.Context) error
	CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error
	AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error
	Close(ctx context.Context)
}

// Names are qualified by namespace only: quoting the DSN's database would make it case-sensitive.
type sqlWarehouseSession struct {
	namespace string
	connect   func(ctx context.Context) (*snowflake.Snowflake, error)

	mu  sync.Mutex // the first table prepared connects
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
			// Refused credentials, role, database or warehouse: a retry can't help, so abort as the classic path does.
			return nil, fmt.Errorf("connecting to snowflake: %w: %w", errAbort, err)
		}
		return nil, fmt.Errorf("connecting to snowflake: %w", err)
	}
	s.mgr = mgr
	return mgr, nil
}

// Credential rejections, as Snowflake's Python connector lists them: https://github.com/snowflakedb/snowflake-connector-python/blob/15c4502836897d59c3afbbeae0cd8053dfbc4bfc/src/snowflake/connector/network.py#L155-L169
var credentialRejections = []int{
	390100, // AUTHORIZATION_FAILURE
	390144, // JWT_TOKEN_INVALID: a key that doesn't match the user's, or an unknown user
	394300, // JWT_TOKEN_INVALID
	394301, // JWT_TOKEN_EXPIRED
	394302, // JWT_TOKEN_NOT_YET_VALID
	394303, // JWT_TOKEN_INVALID_EXPIRATION_TIME
	394304, // JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH
	394305, // JWT_TOKEN_INVALID_ALGORITHM
	394306, // JWT_TOKEN_INVALID_FORMAT
}

// SQLSTATE classes a retry can't fix: 42 (syntax, access, missing object), 22 (data), 0A (unsupported feature).
var permanentSQLStateClasses = []string{"42", "22", "0A"}

// A failed login may be throttling and is retried; refused credentials are caught by [isConnectionRejected].
func isPermanentSQLError(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	if !ok {
		return false
	}
	if sfErr.Number == gosnowflake.ErrRoleNotExist || sfErr.Number == gosnowflake.ErrObjectNotExistOrAuthorized {
		return true
	}
	return slices.ContainsFunc(permanentSQLStateClasses, func(class string) bool { return strings.HasPrefix(sfErr.SQLState, class) })
}

// Errors a retry can't fix abort the table's jobs; others fail them for a retry.
func abortIfPermanent(err error) error {
	if errors.Is(err, errAbort) || !isPermanentSQLError(err) {
		return err
	}
	return fmt.Errorf("%w, %w", errAbort, err)
}

// Not by SQL state: gosnowflake sets 08004 also on a login's 429 or 500, and 08001 on its 502, 503 or 504: https://github.com/snowflakedb/gosnowflake/blob/v2.3.0/auth.go#L206-L236
func isConnectionRejected(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	if !ok {
		return false
	}
	switch sfErr.Number {
	case gosnowflake.ErrRoleNotExist,
		gosnowflake.ErrObjectNotExistOrAuthorized, // database or warehouse
		gosnowflake.ErrCodeFailedToConnect:        // HTTP 401 or 403
		return true
	}
	return slices.Contains(credentialRejections, sfErr.Number)
}

// SHOW COLUMNS, unlike INFORMATION_SCHEMA, needs no warehouse.
func (s *sqlWarehouseSession) Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error) {
	sf, err := s.manager(ctx)
	if err != nil {
		return nil, err
	}
	qualified := whutils.QuoteQualifiedIdentifier(whutils.DoubleQuoteIdentifier, s.namespace, table)
	rows, err := sf.DB.QueryContext(ctx, `SHOW COLUMNS IN TABLE IDENTIFIER(?)`, qualified)
	if err != nil {
		if isObjectNotFound(err) {
			return nil, errTableNotFound
		}
		return nil, fmt.Errorf("showing columns of %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	return scanShowColumns(rows)
}

// SHOW silently truncates at this many rows: https://docs.snowflake.com/en/sql-reference/sql/show-columns#usage-notes
const showColumnsLimit = 10_000

func (s *sqlWarehouseSession) NamespaceColumns(ctx context.Context) (map[string]whutils.ModelTableSchema, bool, error) {
	sf, err := s.manager(ctx)
	if err != nil {
		return nil, false, err
	}
	// Bound via IDENTIFIER, the schema resolves in the session's database; inline it must name the database.
	rows, err := sf.DB.QueryContext(ctx, `SHOW COLUMNS IN SCHEMA IDENTIFIER(?)`, whutils.DoubleQuoteIdentifier(s.namespace))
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

func (s *sqlWarehouseSession) withManager(ctx context.Context, f func(*snowflake.Snowflake) error) error {
	mgr, err := s.manager(ctx)
	if err != nil {
		return err
	}
	return f(mgr)
}

func (s *sqlWarehouseSession) CreateSchema(ctx context.Context) error {
	return s.withManager(ctx, func(mgr *snowflake.Snowflake) error { return mgr.CreateSchema(ctx) })
}

func (s *sqlWarehouseSession) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	return s.withManager(ctx, func(mgr *snowflake.Snowflake) error { return mgr.CreateTable(ctx, table, schema) })
}

func (s *sqlWarehouseSession) AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error {
	return s.withManager(ctx, func(mgr *snowflake.Snowflake) error { return mgr.AddColumns(ctx, table, columns) })
}

func (s *sqlWarehouseSession) Close(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mgr != nil {
		s.mgr.Cleanup(ctx)
		s.mgr = nil
	}
}

type sqlRows interface {
	Columns() ([]string, error)
	Next() bool
	Scan(dest ...any) error
	Err() error
}

const unsupportedDataTypePrefix = "unsupported:"

// Values of columns not typed by us are sent as is, for Snowflake to convert or reject.
func typedColumns(schema whutils.ModelTableSchema) whutils.ModelTableSchema {
	var typed whutils.ModelTableSchema
	for column, dataType := range schema {
		if !strings.HasPrefix(dataType, unsupportedDataTypePrefix) {
			continue
		}
		if typed == nil {
			typed = maps.Clone(schema)
		}
		delete(typed, column)
	}
	if typed == nil {
		return schema
	}
	return typed
}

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

// SHOW COLUMNS doesn't guarantee column order.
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
			// An unmappable type (e.g. GEOGRAPHY) is still a column: forgetting it makes every batch try to add it.
			dataType = unsupportedDataTypePrefix + values[typeIdx].String
		}
		schema[values[nameIdx].String] = dataType
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("reading show columns result: %w", err)
	}
	return tables, count, nil
}

// SHOW COLUMNS' type families (FIXED, OBJECT, ARRAY) aren't in the shared Snowflake type map.
func normaliseShowColumnsType(dataType string) (string, bool) {
	var parsed struct {
		Type  string `json:"type"`
		Scale int64  `json:"scale"`
	}
	if err := jsonrs.Unmarshal([]byte(dataType), &parsed); err != nil {
		return "", false
	}
	columnType := strings.ToUpper(parsed.Type)
	switch columnType {
	case "FIXED":
		columnType = "NUMBER"
	case "OBJECT", "ARRAY":
		columnType = "VARIANT"
	}
	return snowflake.CalculateDataType(columnType, parsed.Scale)
}

// Not gosnowflake's ErrObjectNotExistOrAuthorized (390201), which is a login error.
const sqlCodeObjectDoesNotExist = 2003

func isObjectNotFound(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	return ok && sfErr.Number == sqlCodeObjectDoesNotExist
}

// Locked: tables are prepared in parallel.
type hpSchemas struct {
	mu         sync.Mutex
	cache      map[string]cachedSchema // by namespace + "." + table
	namespaces map[string]time.Time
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

// With a stale schema, fields of missing columns are lost unless the table has ENABLE_SCHEMA_EVOLUTION.
func (m *ManagerV2) forgetTableSchema(namespace, table string) {
	m.schemas.forget(schemaKey(namespace, table))
}

// The default pipe matches columns by name, so a field with no column is lost: any unknown column triggers a re-read.
func (m *ManagerV2) ensureSchema(ctx context.Context, session warehouseSession, namespace, table string, eventSchema whutils.ModelTableSchema) (whutils.ModelTableSchema, error) {
	key := schemaKey(namespace, table)
	// Built lazily: tables with a cached schema log nothing.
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
		// Read back: another pod may have created it, and types don't all read back as created.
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
		return nil, fmt.Errorf("columns of %s still missing after adding them, not sending the batch: %d, e.g. %s", table, len(missing), missing[0].Name)
	}
	m.schemas.set(key, cachedSchema{schema: schema, fetchedAt: m.now()})
	return schema, nil
}

// If SHOW COLUMNS is truncated, the batch's tables are read one by one instead.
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
		log.Infon("SHOW COLUMNS reached its row limit, reading the batch's tables one at a time instead",
			logger.NewIntField("limit", showColumnsLimit), logger.NewIntField("tables", int64(len(tables))))
		source = "namespace_per_table"
		read = m.readTables(ctx, session, tables)
	}
	m.stats.schemaCacheRefresh(source).Increment()
	m.schemas.replaceNamespace(namespace, read, m.now())
	log.Debugn("Read the namespace's columns", logger.NewIntField("tables", int64(len(read))), logger.NewStringField("source", source))
}

func (m *ManagerV2) readTables(ctx context.Context, session warehouseSession, tables []string) map[string]whutils.ModelTableSchema {
	var (
		mu   sync.Mutex
		read = make(map[string]whutils.ModelTableSchema, len(tables))
		g    errgroup.Group
	)
	g.SetLimit(concurrencyLimit(m.config.prepareConcurrency))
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
	_ = g.Wait() // tables not read are read again by ensureSchema
	return read
}

func (m *ManagerV2) createTable(ctx context.Context, session warehouseSession, table string, eventSchema whutils.ModelTableSchema) error {
	err := session.CreateTable(ctx, table, eventSchema)
	if err == nil {
		return nil
	}
	if !isObjectNotFound(err) { // only a missing schema is fixed by creating it
		return fmt.Errorf("creating table %s: %w", table, abortIfPermanent(err))
	}
	m.logger.Infon("Schema missing, creating it", logger.NewStringField("table", table))
	if err := session.CreateSchema(ctx); err != nil {
		return fmt.Errorf("creating schema: %w", abortIfPermanent(err))
	}
	if err := session.CreateTable(ctx, table, eventSchema); err != nil {
		return fmt.Errorf("creating table %s: %w", table, abortIfPermanent(err))
	}
	return nil
}

type cachedSchema struct {
	schema    whutils.ModelTableSchema
	fetchedAt time.Time
}
