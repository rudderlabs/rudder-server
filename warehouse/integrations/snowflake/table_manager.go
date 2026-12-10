package snowflake

import (
	"fmt"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/config"

	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type tableManager interface {
	createTableQuery(schemaIdentifier, tableName string, columns model.TableSchema) string
	addColumnsQuery(schemaIdentifier, tableName string, columnsInfo []whutils.ColumnInfo) (string, error)
}

func newTableManager(config *config.Config, warehouse model.Warehouse) tableManager {
	if warehouse.GetBoolDestinationConfig(model.EnableIcebergSetting) {
		externalVolume := warehouse.GetStringDestinationConfig(config, model.ExternalVolumeSetting)
		return newIcebergTableManager(externalVolume)
	}
	return newStandardTableManager()
}

// for standard Snowflake tables
type standardTableManager struct {
	dataTypesMap map[string]string
}

func newStandardTableManager() tableManager {
	return &standardTableManager{
		dataTypesMap: map[string]string{
			"boolean":  "boolean",
			"int":      "number",
			"bigint":   "number",
			"float":    "double precision",
			"string":   "varchar",
			"datetime": "timestamp_tz",
			"json":     "variant",
		},
	}
}

func (m *standardTableManager) createTableQuery(schemaIdentifier, tableName string, columns model.TableSchema) string {
	return fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s.%s ( %v )`,
		schemaIdentifier, whutils.DoubleQuoteIdentifier(tableName), columnsWithDataTypes(columns, m.dataTypesMap),
	)
}

func (m *standardTableManager) addColumnsQuery(schemaIdentifier, tableName string, columnsInfo []whutils.ColumnInfo) (string, error) {
	var queryBuilder strings.Builder
	fmt.Fprintf(&queryBuilder, `
		ALTER TABLE
		  %s.%s
		ADD COLUMN`,
		schemaIdentifier,
		whutils.DoubleQuoteIdentifier(tableName),
	)

	for _, columnInfo := range columnsInfo {
		fmt.Fprintf(&queryBuilder, ` IF NOT EXISTS %s %s,`, whutils.DoubleQuoteIdentifier(columnInfo.Name), m.dataTypesMap[columnInfo.Type])
	}
	return strings.TrimSuffix(queryBuilder.String(), ",") + ";", nil
}

// for snowflake managed Iceberg tables
type icebergTableManager struct {
	dataTypesMap   map[string]string
	externalVolume string
}

func newIcebergTableManager(externalVolume string) tableManager {
	return &icebergTableManager{
		dataTypesMap: map[string]string{
			"boolean":  "boolean",
			"int":      "number(19,0)", // Iceberg long: number(10,0) rejects common values like epoch milliseconds
			"bigint":   "number(19,0)",
			"float":    "double precision",
			"string":   "varchar",
			"datetime": "timestamp_ntz(6)",
			"json":     "varchar",
		},
		externalVolume: externalVolume,
	}
}

// createTableQuery never replaces an existing table, as for standard tables: callers racing to create the same table
// (e.g. several pods loading the same new table) would otherwise drop the rows the others committed.
func (m *icebergTableManager) createTableQuery(schemaIdentifier, tableName string, columns model.TableSchema) string {
	baseLocation := whutils.TableLocationPath(schemaIdentifier, tableName)
	return fmt.Sprintf(
		`CREATE ICEBERG TABLE IF NOT EXISTS %s.%s ( %v )
		CATALOG = 'SNOWFLAKE'
		EXTERNAL_VOLUME = %s
		BASE_LOCATION = %s`,
		schemaIdentifier, whutils.DoubleQuoteIdentifier(tableName), columnsWithDataTypes(columns, m.dataTypesMap),
		whutils.SQLStringLiteralBackslash(m.externalVolume),
		whutils.SQLStringLiteralBackslash(baseLocation),
	)
}

func (m *icebergTableManager) addColumnsQuery(schemaIdentifier, tableName string, columnsInfo []whutils.ColumnInfo) (string, error) {
	var queryBuilder strings.Builder
	fmt.Fprintf(&queryBuilder, `
		ALTER ICEBERG TABLE
		  %s.%s
		ADD COLUMN`,
		schemaIdentifier,
		whutils.DoubleQuoteIdentifier(tableName),
	)
	for _, columnInfo := range columnsInfo {
		dataType, ok := m.dataTypesMap[columnInfo.Type]
		if !ok {
			return "", fmt.Errorf("invalid data type: %s", columnInfo.Type)
		}
		fmt.Fprintf(&queryBuilder, ` IF NOT EXISTS %s %s,`, whutils.DoubleQuoteIdentifier(columnInfo.Name), dataType)
	}
	return strings.TrimSuffix(queryBuilder.String(), ",") + ";", nil
}

func columnsWithDataTypes(columns model.TableSchema, dataTypesMap map[string]string) string {
	var arr []string
	sortedColumns := getSortedColumnsFromTableSchema(columns)
	for _, name := range sortedColumns {
		arr = append(arr, fmt.Sprintf(`%s %s`, whutils.DoubleQuoteIdentifier(name), dataTypesMap[columns[name]]))
	}
	return strings.Join(arr, ",")
}
