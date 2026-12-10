package snowflake

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	sqlmw "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestTableManager(t *testing.T) {
	columns := model.TableSchema{
		"col1": "boolean",
		"col2": "int",
		"col3": "bigint",
		"col4": "float",
		"col5": "string",
		"col6": "datetime",
		"col7": "json",
	}
	standardWarehouse := model.Warehouse{
		Destination: backendconfig.DestinationT{
			Config: map[string]any{
				"enableIceberg": false,
			},
		},
	}
	icebergWarehouse := model.Warehouse{
		Destination: backendconfig.DestinationT{
			Config: map[string]any{
				"enableIceberg":  true,
				"externalVolume": "myvolume",
			},
		},
	}

	t.Run("TestCreateTableQuery", func(t *testing.T) {
		tests := []struct {
			name                     string
			warehouse                model.Warehouse
			columns                  model.TableSchema
			expectedCreateTableQuery string
		}{
			{
				name:                     "standard table",
				warehouse:                standardWarehouse,
				columns:                  columns,
				expectedCreateTableQuery: "CREATE TABLE IF NOT EXISTS myschema.\"mytable\" ( \"col1\" boolean,\"col2\" number,\"col3\" number,\"col4\" double precision,\"col5\" varchar,\"col6\" timestamp_tz,\"col7\" variant )",
			},
			{
				name:      "iceberg table",
				warehouse: icebergWarehouse,
				columns:   columns,
				expectedCreateTableQuery: `CREATE ICEBERG TABLE IF NOT EXISTS myschema."mytable" ( "col1" boolean,"col2" number(10,0),"col3" number(19,0),"col4" double precision,"col5" varchar,"col6" timestamp_ntz(6),"col7" varchar )
		CATALOG = 'SNOWFLAKE'
		EXTERNAL_VOLUME = 'myvolume'
		BASE_LOCATION = 'myschema/mytable'`,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				manager := newTableManager(config.New(), tt.warehouse)
				result := manager.createTableQuery("myschema", "mytable", tt.columns)
				require.Equal(t, tt.expectedCreateTableQuery, result)
			})
		}
	})

	t.Run("TestAddColumnsQuery", func(t *testing.T) {
		tests := []struct {
			name                    string
			warehouse               model.Warehouse
			additionalColumns       []whutils.ColumnInfo
			expectedAddColumnsQuery string
			expectedError           string
		}{
			{
				name:      "standard table manager",
				warehouse: standardWarehouse,
				additionalColumns: []whutils.ColumnInfo{
					{Name: "new_col1", Type: "string"},
					{Name: "new_col2", Type: "int"},
				},
				expectedAddColumnsQuery: `
		ALTER TABLE
		  myschema."mytable"
		ADD COLUMN IF NOT EXISTS "new_col1" varchar, IF NOT EXISTS "new_col2" number;`,
			},
			{
				name:      "iceberg table",
				warehouse: icebergWarehouse,
				additionalColumns: []whutils.ColumnInfo{
					{Name: "new_col1", Type: "string"},
					{Name: "new_col2", Type: "int"},
				},
				expectedAddColumnsQuery: `
		ALTER ICEBERG TABLE
		  myschema."mytable"
		ADD COLUMN IF NOT EXISTS "new_col1" varchar, IF NOT EXISTS "new_col2" number(10,0);`,
			},
			{
				name:      "iceberg table - invalid data type",
				warehouse: icebergWarehouse,
				additionalColumns: []whutils.ColumnInfo{
					{Name: "col1", Type: "hello"},
				},
				expectedError: "invalid data type: hello",
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				manager := newTableManager(config.New(), tt.warehouse)
				result, err := manager.addColumnsQuery("myschema", "mytable", tt.additionalColumns)

				if tt.expectedError != "" {
					require.EqualError(t, err, tt.expectedError)
				} else {
					require.NoError(t, err)
					require.Equal(t, tt.expectedAddColumnsQuery, result)
				}
			})
		}
	})

	t.Run("TestIcebergQuotesStringLiterals", func(t *testing.T) {
		manager := newIcebergTableManager(`vol\'; DROP TABLE x; --`)
		result := manager.createTableQuery(whutils.DoubleQuoteIdentifier("MYSCHEMA"), `table'y`, model.TableSchema{
			"col1": "string",
		})

		require.Contains(t, result, `CREATE ICEBERG TABLE IF NOT EXISTS "MYSCHEMA"."table'y"`)
		require.Contains(t, result, `EXTERNAL_VOLUME = 'vol\\''; DROP TABLE x; --'`)
		require.Contains(t, result, `BASE_LOCATION = '"MYSCHEMA"/table''y'`)
	})

	t.Run("create table never replaces an existing table", func(t *testing.T) {
		for name, manager := range map[string]tableManager{
			"standard": newStandardTableManager(),
			"iceberg":  newIcebergTableManager("vol"),
		} {
			result := manager.createTableQuery("myschema", "mytable", model.TableSchema{"col1": "string"})
			require.NotContains(t, strings.ToUpper(result), "OR REPLACE", name)
			require.Contains(t, result, "IF NOT EXISTS", name)
		}
	})
}

// Snowpipe Streaming creates its tables through CreateTable, from several pods at once: creating an Iceberg table that
// another pod just created must keep that pod's rows.
func TestCreateTableSnowpipeStreamingIcebergDoesNotReplace(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	warehouse := model.Warehouse{
		Namespace: "RUDDER",
		Destination: backendconfig.DestinationT{
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: whutils.SnowpipeStreaming},
			Config:                map[string]any{"enableIceberg": true, "externalVolume": "VOLUME"},
		},
	}
	sf := New(config.New(), logger.NOP, stats.NOP)
	sf.Warehouse, sf.Namespace = warehouse, warehouse.Namespace
	sf.tableManager = newTableManager(sf.conf, warehouse)
	sf.DB = sqlmw.New(db)

	mock.ExpectExec(regexp.QuoteMeta(`CREATE ICEBERG TABLE IF NOT EXISTS "RUDDER"."TRACKS"`)).WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, sf.CreateTable(context.Background(), "TRACKS", model.TableSchema{"ID": "string"}))
	require.NoError(t, mock.ExpectationsWereMet())
}
