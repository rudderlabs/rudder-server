package snowpipestreaming

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Locked: tables are prepared in parallel.
type hpSchemas struct {
	mu         sync.Mutex
	tables     map[tableKey]cachedSchema
	namespaces map[string]time.Time // when each was last read
}

type tableKey struct{ namespace, table string }

type cachedSchema struct {
	schema    whutils.ModelTableSchema
	fetchedAt time.Time
}

// The default pipe matches columns by name, so a field with no column is lost: any unknown column triggers a re-read.
func (m *ManagerV2) ensureSchema(ctx context.Context, session warehouseSession, namespace, table string, eventSchema whutils.ModelTableSchema) (whutils.ModelTableSchema, error) {
	key := tableKey{namespace: namespace, table: table}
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
	log := m.logger.Withn(logger.NewStringField("table", table), logger.NewStringField("namespace", namespace))

	schema, err := session.Columns(ctx, table)
	switch {
	case errors.Is(err, errTableNotFound):
		log.Infon("Table not found, creating it")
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
		log.Infon("Adding columns", logger.NewIntField("count", int64(len(newColumns))))
		if err := session.AddColumns(ctx, table, newColumns); err != nil {
			return nil, fmt.Errorf("adding columns to %s: %w", table, abortIfPermanent(err))
		}
		// Read back for the types Snowflake stores (an Iceberg json column is varchar), and to check the columns exist.
		if schema, err = session.Columns(ctx, table); err != nil {
			return nil, fmt.Errorf("reading columns after adding them to %s: %w", table, err)
		}
		// The default pipe silently drops a field with no column; classic's SDK rejects the row instead.
		if missing := findNewColumns(eventSchema, schema); len(missing) > 0 {
			return nil, fmt.Errorf("columns of %s still missing after adding them, not sending the batch: %d, e.g. %s", table, len(missing), missing[0].Name)
		}
	}
	m.schemas.set(key, cachedSchema{schema: schema, fetchedAt: m.now()})
	return schema, nil
}

// CREATE TABLE is tried first: a missing schema costs a query only once per namespace.
func (m *ManagerV2) createTable(ctx context.Context, session warehouseSession, table string, eventSchema whutils.ModelTableSchema) error {
	err := session.CreateTable(ctx, table, eventSchema)
	if isObjectNotFound(err) { // only a missing schema is fixed by creating it
		m.logger.Infon("Schema missing, creating it", logger.NewStringField("table", table))
		if err = session.CreateSchema(ctx); err != nil {
			return fmt.Errorf("creating schema: %w", abortIfPermanent(err))
		}
		err = session.CreateTable(ctx, table, eventSchema)
	}
	if err != nil {
		return fmt.Errorf("creating table %s: %w", table, abortIfPermanent(err))
	}
	return nil
}

// One SHOW COLUMNS saves a read per table. If it fails or is truncated, ensureSchema reads each table instead.
func (m *ManagerV2) readNamespace(ctx context.Context, session warehouseSession, namespace string) {
	if read, ok := m.schemas.namespaces[namespace]; ok && m.now().Sub(read) <= m.config.schemaCacheTTL.Load() {
		return
	}
	m.schemas.namespaces[namespace] = m.now() // also on failure: one attempt per TTL, not one per table
	log := m.logger.Withn(logger.NewStringField("namespace", namespace))

	tables, truncated, err := session.NamespaceColumns(ctx)
	switch {
	case err != nil:
		log.Warnn("Failed to read the namespace's columns, reading tables one at a time", obskit.Error(err))
		m.stats.schemaCacheRefresh("namespace_failed").Increment()
		return
	case truncated:
		log.Infon("SHOW COLUMNS reached its row limit, reading tables one at a time", logger.NewIntField("limit", showColumnsLimit))
		m.stats.schemaCacheRefresh("namespace_truncated").Increment()
		return
	}
	m.stats.schemaCacheRefresh("namespace_show_columns").Increment()
	m.schemas.replaceNamespace(namespace, tables, m.now())
	log.Debugn("Read the namespace's columns", logger.NewIntField("tables", int64(len(tables))))
}

// With a stale schema, fields of missing columns are lost unless the table has ENABLE_SCHEMA_EVOLUTION.
func (m *ManagerV2) forgetTableSchema(namespace, table string) {
	m.schemas.forget(tableKey{namespace: namespace, table: table})
}

func (s *hpSchemas) get(key tableKey) (cachedSchema, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cached, ok := s.tables[key]
	return cached, ok
}

func (s *hpSchemas) set(key tableKey, cached cachedSchema) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tables[key] = cached
}

func (s *hpSchemas) forget(key tableKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tables, key)
}

func (s *hpSchemas) replaceNamespace(namespace string, tables map[string]whutils.ModelTableSchema, readAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.tables, func(key tableKey, _ cachedSchema) bool { return key.namespace == namespace })
	for table, schema := range tables {
		s.tables[tableKey{namespace: namespace, table: table}] = cachedSchema{schema: schema, fetchedAt: readAt}
	}
}

// Values of columns not typed by us are sent as is, for Snowflake to convert or reject.
func typedColumns(schema whutils.ModelTableSchema) whutils.ModelTableSchema {
	return lo.OmitByValues(schema, []string{unsupportedDataType})
}
