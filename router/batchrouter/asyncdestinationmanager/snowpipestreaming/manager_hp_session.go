package snowpipestreaming

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	"github.com/snowflakedb/gosnowflake/v2"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const (
	// SHOW silently truncates at this many rows: https://docs.snowflake.com/en/sql-reference/sql/show-columns#usage-notes
	showColumnsLimit    = 10_000
	unsupportedDataType = "unsupported"
	// Not gosnowflake's ErrObjectNotExistOrAuthorized (390201), which is a login error.
	sqlCodeObjectDoesNotExist = 2003
)

var errTableNotFound = errors.New("table not found")

// None of these queries resume the customer's warehouse. Safe for concurrent use on different tables.
type warehouseSession interface {
	Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error)
	NamespaceColumns(ctx context.Context) (tables map[string]whutils.ModelTableSchema, truncated bool, err error)
	CreateSchema(ctx context.Context) error
	CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error
	AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error
	Close(ctx context.Context)
}

// Names are qualified by namespace only: quoting the DSN's database would make it case-sensitive.
type snowflakeSession struct {
	namespace string
	connect   func(ctx context.Context) (*snowflake.Snowflake, error) // on first use: an upload of cached tables never logs in

	mu    sync.Mutex // the first table prepared connects
	sf    *snowflake.Snowflake
	sfErr error // kept for the upload: every table would otherwise connect again
}

// Kept open across uploads to avoid a login each. Replaced after sessionMaxAge: without client_session_keep_alive the
// master token expires, and every query then fails on the kept connection.
type sharedSession struct {
	warehouseSession
	conf     destConfig // what the session was opened for
	openedAt time.Time
	uses     int // an idle timer set before the last upload closes nothing
	timer    *time.Timer
}

type sqlRows interface {
	Columns() ([]string, error)
	Next() bool
	Scan(dest ...any) error
	Err() error
}

func (m *ManagerV2) newSnowflakeSession(destConf *destConfig) warehouseSession {
	namespace := destConf.Namespace
	return &snowflakeSession{
		namespace: namespace,
		connect: func(ctx context.Context) (*snowflake.Snowflake, error) {
			return m.connectSnowflake(ctx, namespace)
		},
	}
}

// A session of another config, or older than sessionMaxAge, is replaced. The state must stay locked until
// [ManagerV2.releaseSession].
func (m *ManagerV2) acquireSession(ctx context.Context, destConf *destConfig) *sharedSession {
	st := m.state
	st.sessionMu.Lock()
	defer st.sessionMu.Unlock()
	now := m.now()
	if s := st.session; s != nil {
		if s.timer != nil {
			s.timer.Stop()
		}
		maxAge := m.config.sessionMaxAge.Load()
		tooOld := maxAge > 0 && now.Sub(s.openedAt) >= maxAge
		if s.conf == *destConf && !tooOld {
			s.uses++
			return s
		}
		st.session = nil
		s.Close(ctx)
	}
	st.session = &sharedSession{warehouseSession: m.newWarehouseSession(destConf), conf: *destConf, openedAt: now, uses: 1}
	return st.session
}

// releaseSession closes the session once idle for sessionIdleTimeout.
func (m *ManagerV2) releaseSession(ctx context.Context, s *sharedSession) {
	st := m.state
	st.sessionMu.Lock()
	defer st.sessionMu.Unlock()
	if st.session != s {
		return
	}
	failed, ok := s.warehouseSession.(*snowflakeSession)
	idle := m.config.sessionIdleTimeout.Load()
	if idle <= 0 || ok && failed.connectFailed() { // the next upload connects again
		st.session = nil
		s.Close(ctx)
		return
	}
	uses := s.uses
	s.timer = time.AfterFunc(idle, func() {
		st.sessionMu.Lock()
		idle := st.session == s && s.uses == uses
		if idle {
			st.session = nil
		}
		st.sessionMu.Unlock()
		if idle {
			// Unlocked: closing talks to Snowflake, and nothing else uses the session anymore.
			s.Close(context.Background())
		}
	})
}

// Not via the warehouse factory: its stats decorator hides the connection SHOW COLUMNS needs.
func (m *ManagerV2) connectSnowflake(ctx context.Context, namespace string) (*snowflake.Snowflake, error) {
	sf := snowflake.New(m.base.appConfig, m.base.logger, m.statsFactory)
	sf.SetConnectionTimeout(whutils.GetConnectionTimeout(m.destination.DestinationDefinition.Name, m.destination.ID))
	modelWarehouse := whutils.ModelWarehouse{
		WorkspaceID: m.destination.WorkspaceID,
		Destination: *m.destination,
		Namespace:   namespace,
		Type:        m.destination.DestinationDefinition.Name,
		Identifier:  m.destination.WorkspaceID + ":" + m.destination.ID,
	}
	if err := sf.Setup(ctx, modelWarehouse, whutils.NewNoOpUploader()); err != nil {
		return nil, fmt.Errorf("setting up snowflake: %w", err)
	}
	sf.DB.SetMaxOpenConns(concurrencyLimit(m.config.maxSQLConns))
	return sf, nil
}

func (s *snowflakeSession) connected(ctx context.Context) (*snowflake.Snowflake, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sf != nil || s.sfErr != nil {
		return s.sf, s.sfErr
	}
	sf, err := s.connect(ctx)
	if isConnectionRejected(err) {
		err = fmt.Errorf("%w: %w", errAbort, err) // a retry can't help: abort, as classic does
	}
	if err != nil {
		s.sfErr = fmt.Errorf("connecting to snowflake: %w", err)
		return nil, s.sfErr
	}
	s.sf = sf
	return sf, nil
}

// Logins a retry can't fix. The 39xxxx codes are credential rejections, as Snowflake's Python connector lists them: https://github.com/snowflakedb/snowflake-connector-python/blob/15c4502836897d59c3afbbeae0cd8053dfbc4bfc/src/snowflake/connector/network.py#L155-L169
var loginRejections = []int{
	gosnowflake.ErrRoleNotExist,
	gosnowflake.ErrObjectNotExistOrAuthorized, // database or warehouse
	gosnowflake.ErrCodeFailedToConnect,        // HTTP 401 or 403
	390100,                                    // AUTHORIZATION_FAILURE
	390144,                                    // JWT_TOKEN_INVALID: a key that doesn't match the user's, or an unknown user
	394300,                                    // JWT_TOKEN_INVALID
	394301,                                    // JWT_TOKEN_EXPIRED
	394302,                                    // JWT_TOKEN_NOT_YET_VALID
	394303,                                    // JWT_TOKEN_INVALID_EXPIRATION_TIME
	394304,                                    // JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH
	394305,                                    // JWT_TOKEN_INVALID_ALGORITHM
	394306,                                    // JWT_TOKEN_INVALID_FORMAT
}

// SQLSTATE classes a retry can't fix: 42 (syntax, access, missing object), 22 (data), 0A (unsupported feature).
var permanentSQLStateClasses = []string{"42", "22", "0A"}

// Errors a retry can't fix abort the table's jobs; others fail them for a retry.
func abortIfPermanent(err error) error {
	if errors.Is(err, errAbort) || !isPermanentSQLError(err) {
		return err
	}
	return fmt.Errorf("%w, %w", errAbort, err)
}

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

// Not by SQL state: gosnowflake sets 08004 also on a login's 429 or 500, and 08001 on its 502, 503 or 504: https://github.com/snowflakedb/gosnowflake/blob/v2.3.0/auth.go#L206-L236
func isConnectionRejected(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	if !ok {
		return false
	}
	return slices.Contains(loginRejections, sfErr.Number)
}

func (s *snowflakeSession) withSnowflake(ctx context.Context, f func(*snowflake.Snowflake) error) error {
	sf, err := s.connected(ctx)
	if err != nil {
		return err
	}
	return f(sf)
}

// SHOW COLUMNS, unlike INFORMATION_SCHEMA, needs no warehouse.
func (s *snowflakeSession) Columns(ctx context.Context, table string) (whutils.ModelTableSchema, error) {
	sf, err := s.connected(ctx)
	if err != nil {
		return nil, err
	}
	qualified := whutils.QuoteQualifiedIdentifier(whutils.DoubleQuoteIdentifier, s.namespace, table)
	rows, err := sf.DB.QueryContext(ctx, `SHOW COLUMNS IN TABLE IDENTIFIER(?)`, qualified)
	if isObjectNotFound(err) {
		err = errTableNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("showing columns of %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	tables, err := scanShowColumnsByTable(rows)
	if err != nil {
		return nil, err
	}
	return lo.Assign(lo.Values(tables)...), nil // one table, though its name may be spelled otherwise
}

func (s *snowflakeSession) NamespaceColumns(ctx context.Context) (map[string]whutils.ModelTableSchema, bool, error) {
	sf, err := s.connected(ctx)
	if err != nil {
		return nil, false, err
	}
	// Bound via IDENTIFIER, the schema resolves in the session's database; inline it must name the database.
	rows, err := sf.DB.QueryContext(ctx, `SHOW COLUMNS IN SCHEMA IDENTIFIER(?)`, whutils.DoubleQuoteIdentifier(s.namespace))
	if isObjectNotFound(err) {
		return map[string]whutils.ModelTableSchema{}, false, nil // created with the first table
	}
	if err != nil {
		return nil, false, fmt.Errorf("showing columns of namespace %s: %w", s.namespace, err)
	}
	defer func() { _ = rows.Close() }()
	tables, err := scanShowColumnsByTable(rows)
	if err != nil {
		return nil, false, err
	}
	columns := lo.SumBy(lo.Values(tables), func(t whutils.ModelTableSchema) int { return len(t) }) // one row each
	return tables, columns >= showColumnsLimit, nil
}

func (s *snowflakeSession) CreateSchema(ctx context.Context) error {
	return s.withSnowflake(ctx, func(sf *snowflake.Snowflake) error { return sf.CreateSchema(ctx) })
}

func (s *snowflakeSession) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	return s.withSnowflake(ctx, func(sf *snowflake.Snowflake) error { return sf.CreateTable(ctx, table, schema) })
}

func (s *snowflakeSession) AddColumns(ctx context.Context, table string, columns []whutils.ColumnInfo) error {
	return s.withSnowflake(ctx, func(sf *snowflake.Snowflake) error { return sf.AddColumns(ctx, table, columns) })
}

func (s *snowflakeSession) connectFailed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sfErr != nil
}

func (s *snowflakeSession) Close(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sf != nil {
		s.sf.Cleanup(ctx)
		s.sf = nil
	}
}

// Result columns are found by name: SHOW COLUMNS doesn't fix their position.
func scanShowColumnsByTable(rows sqlRows) (map[string]whutils.ModelTableSchema, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("reading show columns result: %w", err)
	}
	index := func(name string) int {
		return slices.IndexFunc(cols, func(c string) bool { return strings.EqualFold(c, name) })
	}
	tableIdx, nameIdx, typeIdx := index("table_name"), index("column_name"), index("data_type")
	if tableIdx < 0 || nameIdx < 0 || typeIdx < 0 {
		return nil, fmt.Errorf("reading show columns result: missing table_name, column_name or data_type in %v", cols)
	}

	tables := make(map[string]whutils.ModelTableSchema)
	values := make([]sql.NullString, len(cols))
	dest := lo.Map(values, func(_ sql.NullString, i int) any { return &values[i] })
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scanning show columns result: %w", err)
		}
		table, column := values[tableIdx].String, values[nameIdx].String
		dataType, ok := normaliseShowColumnsType(values[typeIdx].String)
		if !ok {
			// An unmappable type (e.g. GEOGRAPHY) is still a column: dropped, the check after adding columns would fail every batch.
			dataType = unsupportedDataType
		}
		if tables[table] == nil {
			tables[table] = make(whutils.ModelTableSchema)
		}
		tables[table][column] = dataType
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading show columns result: %w", err)
	}
	return tables, nil
}

// SHOW COLUMNS reports the type as JSON, e.g. {"type":"FIXED","precision":38,"scale":2}.
func normaliseShowColumnsType(dataType string) (string, bool) {
	var parsed struct {
		Type  string `json:"type"`
		Scale int64  `json:"scale"`
	}
	if err := jsonrs.Unmarshal([]byte(dataType), &parsed); err != nil {
		return "", false
	}
	return snowflake.CalculateDataType(strings.ToUpper(parsed.Type), parsed.Scale)
}

func isObjectNotFound(err error) bool {
	sfErr, ok := errors.AsType[*gosnowflake.SnowflakeError](err)
	return ok && sfErr.Number == sqlCodeObjectDoesNotExist
}
