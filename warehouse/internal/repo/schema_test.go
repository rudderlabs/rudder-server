package repo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	migrator "github.com/rudderlabs/rudder-server/services/sql-migrator"
	sqlmiddleware "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/internal/repo"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestWHSchemasRepo(t *testing.T) {
	const (
		sourceID        = "source_id"
		namespace       = "namespace"
		destinationID   = "destination_id"
		destinationType = "destination_type"
		notFound        = "not_found"
	)

	testCases := []struct {
		name                 string
		enableJsonbToText    bool
		enableLz4Compression bool
	}{
		{
			name:                 "default",
			enableJsonbToText:    false,
			enableLz4Compression: false,
		},
		{
			name:              "enable jsonb to text",
			enableJsonbToText: true,
		},
		{
			name:                 "enable lz4 compression",
			enableLz4Compression: true,
		},
		{
			name:                 "enable jsonb to text and lz4 compression",
			enableJsonbToText:    true,
			enableLz4Compression: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defaultConfig := func() *config.Config {
				conf := config.New()
				conf.Set("Warehouse.enableJsonbToText", tc.enableJsonbToText)
				conf.Set("Warehouse.enableLz4Compression", tc.enableLz4Compression)
				return conf
			}

			t.Run("Namespace level", func(t *testing.T) {
				conf := defaultConfig()
				db, ctx := setupDB(t), context.Background()
				err := (&migrator.Migrator{
					Handle:          db.DB,
					MigrationsTable: "warehouse_runalways_migrations",
				}).MigrateFromTemplates("warehouse_always", map[string]any{
					"config": conf,
				})
				require.NoError(t, err)

				var (
					now = time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
					r   = repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
						return now
					}))
				)

				cancelledCtx, cancel := context.WithCancel(context.Background())
				cancel()

				var (
					schemaModel = model.Schema{
						"table_name_1": {
							"column_name_1": "string",
							"column_name_2": "int",
							"column_name_3": "boolean",
							"column_name_4": "float",
							"column_name_5": "bigint",
							"column_name_6": "json",
							"column_name_7": "text",
						},
						"table_name_2": {
							"column_name_1": "string",
							"column_name_2": "int",
							"column_name_3": "boolean",
							"column_name_4": "float",
							"column_name_5": "bigint",
							"column_name_6": "json",
							"column_name_7": "text",
						},
					}
					schema = model.WHSchema{
						SourceID:        sourceID,
						Namespace:       namespace,
						DestinationID:   destinationID,
						DestinationType: destinationType,
						Schema:          schemaModel,
						CreatedAt:       now,
						UpdatedAt:       now,
						ExpiresAt:       now.Add(time.Hour),
					}
				)

				t.Run("Insert", func(t *testing.T) {
					t.Log("new")
					err := r.Insert(ctx, &schema)
					require.NoError(t, err)

					t.Log("duplicate")
					err = r.Insert(ctx, &schema)
					require.NoError(t, err)

					t.Log("cancelled context")
					err = r.Insert(cancelledCtx, &schema)
					require.ErrorIs(t, err, context.Canceled)
				})

				t.Run("GetForNamespace", func(t *testing.T) {
					expectedSchema, err := r.GetForNamespace(ctx, destinationID, namespace)
					require.NoError(t, err)
					require.Equal(t, sourceID, expectedSchema.SourceID)
					require.Equal(t, namespace, expectedSchema.Namespace)
					require.Equal(t, destinationID, expectedSchema.DestinationID)
					require.Equal(t, destinationType, expectedSchema.DestinationType)
					require.Equal(t, schemaModel, expectedSchema.Schema)
					require.Equal(t, now, expectedSchema.CreatedAt)
					require.Equal(t, now, expectedSchema.UpdatedAt)
					require.Equal(t, now.Add(time.Hour), expectedSchema.ExpiresAt)

					t.Log("cancelled context")
					_, err = r.GetForNamespace(cancelledCtx, destinationID, namespace)
					require.ErrorIs(t, err, context.Canceled)

					t.Log("not found")
					expectedSchema, err = r.GetForNamespace(ctx, notFound, notFound)
					require.NoError(t, err)
					require.Empty(t, expectedSchema)
				})

				t.Run("GetNamespace", func(t *testing.T) {
					expectedNamespace, err := r.GetNamespace(ctx, sourceID, destinationID)
					require.NoError(t, err)
					require.Equal(t, expectedNamespace, namespace)

					t.Log("cancelled context")
					_, err = r.GetNamespace(cancelledCtx, sourceID, destinationID)
					require.ErrorIs(t, err, context.Canceled)

					t.Log("not found")
					expectedNamespace, err = r.GetNamespace(ctx, notFound, notFound)
					require.NoError(t, err)
					require.Empty(t, expectedNamespace, expectedNamespace)
				})

				t.Run("GetTablesForConnection", func(t *testing.T) {
					connection := warehouseutils.SourceIDDestinationID{SourceID: sourceID, DestinationID: destinationID}
					expectedTableNames, err := r.GetTablesForConnection(ctx, []warehouseutils.SourceIDDestinationID{connection})
					require.NoError(t, err)
					require.Len(t, expectedTableNames, 1)
					require.Equal(t, sourceID, expectedTableNames[0].SourceID)
					require.Equal(t, destinationID, expectedTableNames[0].DestinationID)
					require.Equal(t, namespace, expectedTableNames[0].Namespace)
					require.ElementsMatch(t, []string{"table_name_1", "table_name_2"}, expectedTableNames[0].Tables)

					t.Log("cancelled context")
					_, err = r.GetTablesForConnection(cancelledCtx, []warehouseutils.SourceIDDestinationID{connection})
					require.ErrorIs(t, err, context.Canceled)

					t.Log("not found")
					expectedTableNames, err = r.GetTablesForConnection(ctx,
						[]warehouseutils.SourceIDDestinationID{{SourceID: notFound, DestinationID: notFound}})
					require.NoError(t, err)
					require.Empty(t, expectedTableNames, expectedTableNames)

					t.Log("empty")
					_, err = r.GetTablesForConnection(ctx, []warehouseutils.SourceIDDestinationID{})
					require.EqualError(t, err, errors.New("no source id and destination id pairs provided").Error())

					t.Log("multiple")
					latestNamespace := "latest_namespace"
					schemaLatest := model.WHSchema{
						SourceID:        sourceID,
						Namespace:       latestNamespace,
						DestinationID:   destinationID,
						DestinationType: destinationType,
						Schema:          schemaModel,
						CreatedAt:       now,
						UpdatedAt:       now,
					}
					err = r.Insert(ctx, &schemaLatest)
					require.NoError(t, err)
					expectedTableNames, err = r.GetTablesForConnection(ctx, []warehouseutils.SourceIDDestinationID{connection})
					require.NoError(t, err)
					require.Len(t, expectedTableNames, 1)
					require.Equal(t, sourceID, expectedTableNames[0].SourceID)
					require.Equal(t, destinationID, expectedTableNames[0].DestinationID)
					require.Equal(t, latestNamespace, expectedTableNames[0].Namespace)
					require.ElementsMatch(t, []string{"table_name_1", "table_name_2"}, expectedTableNames[0].Tables)
				})

				t.Run("SetExpiryForDestination", func(t *testing.T) {
					err := r.SetExpiryForDestination(ctx, destinationID, now)
					require.NoError(t, err)

					err = r.Insert(ctx, &schema)
					require.NoError(t, err)

					expiryTime := now.Add(2 * time.Hour)
					err = r.SetExpiryForDestination(ctx, destinationID, expiryTime)
					require.NoError(t, err)

					updatedSchema, err := r.GetForNamespace(ctx, destinationID, namespace)
					require.NoError(t, err)
					require.Equal(t, expiryTime, updatedSchema.ExpiresAt)
				})

				t.Run("Insert schema propagation to all connections with same destination_id and namespace", func(t *testing.T) {
					// Create first connection schema
					firstConnectionSchema := schema
					err := r.Insert(ctx, &firstConnectionSchema)
					require.NoError(t, err)

					// Create second connection schema with same destination_id and namespace
					secondConnectionSchema := firstConnectionSchema
					secondConnectionSchema.SourceID = "other_source_id"
					secondConnectionSchema.ID = 0 // Reset ID for new insert
					err = r.Insert(ctx, &secondConnectionSchema)
					require.NoError(t, err)

					// Verify both connections have the same initial schema
					firstRetrieved, err := r.GetForNamespace(ctx, firstConnectionSchema.DestinationID, firstConnectionSchema.Namespace)
					require.NoError(t, err)
					require.Equal(t, firstConnectionSchema.Schema, firstRetrieved.Schema)

					secondRetrieved, err := r.GetForNamespace(ctx, secondConnectionSchema.DestinationID, secondConnectionSchema.Namespace)
					require.NoError(t, err)
					require.Equal(t, firstConnectionSchema.Schema, secondRetrieved.Schema)

					// Update the first connection with new schema data
					updatedSchema := firstConnectionSchema
					updatedSchema.Schema = model.Schema{
						"new_table": {
							"new_column": "string",
						},
					}
					updatedSchema.ID = 0 // Reset ID for new insert
					err = r.Insert(ctx, &updatedSchema)
					require.NoError(t, err)

					// Verify both connections are updated with the new schema
					firstRetrieved, err = r.GetForNamespace(ctx, firstConnectionSchema.DestinationID, firstConnectionSchema.Namespace)
					require.NoError(t, err)
					require.Equal(t, updatedSchema.Schema, firstRetrieved.Schema)

					secondRetrieved, err = r.GetForNamespace(ctx, secondConnectionSchema.DestinationID, secondConnectionSchema.Namespace)
					require.NoError(t, err)
					require.Equal(t, updatedSchema.Schema, secondRetrieved.Schema)
				})
			})

			t.Run("Table level", func(t *testing.T) {
				conf := defaultConfig()
				conf.Set("Warehouse.enableTableLevelSchema", true)

				db, ctx := setupDB(t), context.Background()
				err := (&migrator.Migrator{
					Handle:          db.DB,
					MigrationsTable: "warehouse_runalways_migrations",
				}).MigrateFromTemplates("warehouse_always", map[string]any{
					"config": conf,
				})
				require.NoError(t, err)

				var (
					now = time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
					r   = repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
						return now
					}))
				)

				cancelledCtx, cancel := context.WithCancel(context.Background())
				cancel()

				var (
					schemaModel = model.Schema{
						"table_name_1": {
							"column_name_1": "string",
							"column_name_2": "int",
							"column_name_3": "boolean",
							"column_name_4": "float",
							"column_name_5": "bigint",
							"column_name_6": "json",
							"column_name_7": "text",
						},
						"table_name_2": {
							"column_name_1": "string",
							"column_name_2": "int",
							"column_name_3": "boolean",
							"column_name_4": "float",
							"column_name_5": "bigint",
							"column_name_6": "json",
							"column_name_7": "text",
						},
					}
					schema = model.WHSchema{
						SourceID:        sourceID,
						Namespace:       namespace,
						DestinationID:   destinationID,
						DestinationType: destinationType,
						Schema:          schemaModel,
						CreatedAt:       now,
						UpdatedAt:       now,
						ExpiresAt:       now.Add(time.Hour),
					}
				)

				t.Run("Insert", func(t *testing.T) {
					t.Log("new")
					err := r.Insert(ctx, &schema)
					require.NoError(t, err)

					t.Log("duplicate")
					err = r.Insert(ctx, &schema)
					require.NoError(t, err)

					t.Log("cancelled context")
					err = r.Insert(cancelledCtx, &schema)
					require.ErrorIs(t, err, context.Canceled)
				})

				t.Run("GetForNamespace (already populated)", func(t *testing.T) {
					expectedSchema, err := r.GetForNamespace(ctx, destinationID, namespace)
					require.NoError(t, err)
					require.Equal(t, sourceID, expectedSchema.SourceID)
					require.Equal(t, namespace, expectedSchema.Namespace)
					require.Equal(t, destinationID, expectedSchema.DestinationID)
					require.Equal(t, destinationType, expectedSchema.DestinationType)
					require.Equal(t, schemaModel, expectedSchema.Schema)
					require.Equal(t, now, expectedSchema.CreatedAt)
					require.Equal(t, now, expectedSchema.UpdatedAt)
					require.Equal(t, now.Add(time.Hour), expectedSchema.ExpiresAt)

					t.Log("cancelled context")
					_, err = r.GetForNamespace(cancelledCtx, destinationID, namespace)
					require.ErrorIs(t, err, context.Canceled)

					t.Log("not found")
					expectedSchema, err = r.GetForNamespace(ctx, notFound, notFound)
					require.NoError(t, err)
					require.Empty(t, expectedSchema)
				})

				t.Run("GetForNamespace (not already populated)", func(t *testing.T) {
					rs1 := repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
						return now
					}))
					err := rs1.Insert(ctx, &model.WHSchema{
						SourceID:        "source_id_1",
						Namespace:       "namespace_1",
						DestinationID:   "destination_id_1",
						DestinationType: destinationType,
						Schema:          schemaModel,
						CreatedAt:       now,
						UpdatedAt:       now,
						ExpiresAt:       now.Add(time.Hour),
					})
					require.NoError(t, err)

					rs2 := repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
						return now
					}))
					expectedSchema, err := rs2.GetForNamespace(ctx, "destination_id_1", "namespace_1")
					require.NoError(t, err)
					require.Equal(t, "source_id_1", expectedSchema.SourceID)
					require.Equal(t, "namespace_1", expectedSchema.Namespace)
					require.Equal(t, "destination_id_1", expectedSchema.DestinationID)
					require.Equal(t, destinationType, expectedSchema.DestinationType)
					require.Equal(t, schemaModel, expectedSchema.Schema)
					require.Equal(t, now, expectedSchema.CreatedAt)
					require.Equal(t, now, expectedSchema.UpdatedAt)
					require.Equal(t, now.Add(time.Hour), expectedSchema.ExpiresAt)

					// Verify that the table-level schemas are populated
					tableLevelSchemasQuery, err := db.QueryContext(ctx, "SELECT table_name, schema FROM wh_schemas WHERE destination_id = $1 AND namespace = $2 AND table_name != '';", "destination_id_1", "namespace_1")
					require.NoError(t, err)
					defer func() { _ = tableLevelSchemasQuery.Close() }()

					type TableLevelSchema struct {
						TableName string
						Schema    model.TableSchema
					}

					var tableLevelSchemasResult []TableLevelSchema
					var tableLevelSchema TableLevelSchema
					for tableLevelSchemasQuery.Next() {
						var schemaRaw []byte
						err = tableLevelSchemasQuery.Scan(&tableLevelSchema.TableName, &schemaRaw)
						require.NoError(t, err)
						err = jsonrs.Unmarshal(schemaRaw, &tableLevelSchema.Schema)
						require.NoError(t, err)
						tableLevelSchemasResult = append(tableLevelSchemasResult, tableLevelSchema)
					}
					require.ElementsMatch(t, []TableLevelSchema{
						{TableName: "table_name_1", Schema: schemaModel["table_name_1"]},
						{TableName: "table_name_2", Schema: schemaModel["table_name_2"]},
					}, tableLevelSchemasResult)
				})

				t.Run("Empty schema", func(t *testing.T) {
					emptySchema := model.WHSchema{
						SourceID:        "empty_source_id_1",
						Namespace:       "empty_namespace_1",
						DestinationID:   "empty_destination_id_1",
						DestinationType: destinationType,
						Schema:          map[string]model.TableSchema{},
						CreatedAt:       now,
						UpdatedAt:       now,
						ExpiresAt:       now.Add(time.Hour),
					}

					err := r.Insert(ctx, &emptySchema)
					require.NoError(t, err)

					expectedSchema, err := r.GetForNamespace(ctx, "empty_destination_id_1", "empty_namespace_1")
					require.NoError(t, err)
					require.Empty(t, expectedSchema.Schema)
				})
			})
		})
	}
}

func TestWHSchemasRepo_GetForNamespace(t *testing.T) {
	t.Run("SourceID ordering", func(t *testing.T) {
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		db, ctx := setupDB(t), context.Background()
		now := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		r := repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
			return now
		}))

		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_2",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))
		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_1",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))

		expectedSchema, err := r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, "source_id_2", expectedSchema.SourceID)
		require.Equal(t, "namespace_1", expectedSchema.Namespace)
		require.Equal(t, "destination_id_1", expectedSchema.DestinationID)
		require.Equal(t, "destination_type_1", expectedSchema.DestinationType)
		require.Equal(t, model.Schema{
			"table_name_1": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
		}, expectedSchema.Schema)
		require.Equal(t, now, expectedSchema.CreatedAt)
		require.Equal(t, now, expectedSchema.UpdatedAt)
	})

	t.Run("Unwanted fetch schema", func(t *testing.T) {
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		db, ctx := setupDB(t), context.Background()
		now := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		r := repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
			return now
		}))

		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_1",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
				"table_name_2": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))
		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_2",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
				"table_name_2": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))

		expectedSchema, err := r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, model.Schema{
			"table_name_1": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
			"table_name_2": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
		}, expectedSchema.Schema)

		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_1",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
				"table_name_3": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))

		expectedSchema, err = r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, model.Schema{
			"table_name_1": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
			"table_name_3": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
		}, expectedSchema.Schema)
	})

	t.Run("Populate CreatedAt and UpdatedAt", func(t *testing.T) {
		db, ctx := setupDB(t), context.Background()
		now1 := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		r1 := repo.NewWHSchemas(db, config.New(), logger.NOP, repo.WithNow(func() time.Time {
			return now1
		}))

		require.NoError(t, r1.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id",
			Namespace:       "namespace",
			DestinationID:   "destination_id",
			DestinationType: "destination_type",
			Schema: model.Schema{
				"table_name": {
					"column_name_1": "string",
					"column_name_2": "int",
					"column_name_3": "boolean",
				},
			},
		}))

		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		now2 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		r2 := repo.NewWHSchemas(db, conf, logger.NOP, repo.WithNow(func() time.Time {
			return now2
		}))
		expectedSchema, err := r2.GetForNamespace(ctx, "destination_id", "namespace")
		require.NoError(t, err)
		require.Equal(t, "source_id", expectedSchema.SourceID)
		require.Equal(t, "namespace", expectedSchema.Namespace)
		require.Equal(t, "destination_id", expectedSchema.DestinationID)
		require.Equal(t, "destination_type", expectedSchema.DestinationType)
		require.Equal(t, model.Schema{
			"table_name": {
				"column_name_1": "string",
				"column_name_2": "int",
				"column_name_3": "boolean",
			},
		}, expectedSchema.Schema)
		require.Equal(t, now1, expectedSchema.CreatedAt)
		require.Equal(t, now1, expectedSchema.UpdatedAt)

		var tableLevelSchemaCreatedAt, tableLevelSchemaUpdatedAt time.Time
		err = db.QueryRowContext(ctx, "SELECT created_at, updated_at FROM wh_schemas WHERE source_id = $1 AND destination_id = $2 AND table_name = $3;", "source_id", "destination_id", "table_name").Scan(&tableLevelSchemaCreatedAt, &tableLevelSchemaUpdatedAt)
		require.NoError(t, err)
		require.Equal(t, now2, tableLevelSchemaCreatedAt.UTC())
		require.Equal(t, now2, tableLevelSchemaUpdatedAt.UTC())
	})
	t.Run("Table-level schema drift", func(t *testing.T) {
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		db, ctx := setupDB(t), context.Background()
		r := repo.NewWHSchemas(db, conf, logger.NOP)

		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_1",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema: model.Schema{
				"table_name_1": {"column_name_1": "string"},
			},
			ExpiresAt: time.Now().Add(time.Hour),
		}))

		// drift the table-level copy away from the parent
		_, err := db.ExecContext(ctx, `UPDATE wh_schemas SET schema = '{"column_name_1":"int"}' WHERE destination_id = 'destination_id_1' AND namespace = 'namespace_1' AND table_name = 'table_name_1';`)
		require.NoError(t, err)

		// The read doesn't fail: both copies are rewritten with their merge (the table-level
		// type wins), and the schema is expired so the upload refetches it from the warehouse.
		want := model.Schema{"table_name_1": {"column_name_1": "int"}}
		got, err := r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, want, got.Schema)
		require.False(t, got.ExpiresAt.After(time.Now()), "schema must be expired")

		require.Equal(t, map[string]string{
			"":             `{"table_name_1": {"column_name_1": "int"}}`,
			"table_name_1": `{"column_name_1": "int"}`,
		}, schemaRows(t, db, "source_id_1"))

		// The copies agree now: the next read returns the same schema.
		got, err = r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, want, got.Schema)
	})
	t.Run("Parent schema missing a table the table-level rows have", func(t *testing.T) {
		// The state of the 3 Dec 2026 outage: every parent lost a new table, while
		// table-level rows for it existed for some sources.
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		db, ctx := setupDB(t), context.Background()
		r := repo.NewWHSchemas(db, conf, logger.NOP)

		withNew := model.Schema{
			"existing": {"id": "string"},
			"new":      {"id": "string", "code": "string"},
		}
		for _, src := range []string{"source_id_1", "source_id_2"} {
			require.NoError(t, r.Insert(ctx, &model.WHSchema{
				SourceID:        src,
				Namespace:       "namespace_1",
				DestinationID:   "destination_id_1",
				DestinationType: "destination_type_1",
				Schema:          withNew,
				ExpiresAt:       time.Now().Add(time.Hour),
			}))
		}
		_, err := db.ExecContext(ctx, `UPDATE wh_schemas SET schema = '{"existing":{"id":"string"}}' WHERE destination_id = 'destination_id_1' AND table_name = '';`)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, `DELETE FROM wh_schemas WHERE source_id = 'source_id_2' AND table_name = 'new';`)
		require.NoError(t, err)

		got, err := r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, withNew, got.Schema)
		require.False(t, got.ExpiresAt.After(time.Now()), "schema must be expired")

		want := map[string]string{
			"":         `{"new": {"id": "string", "code": "string"}, "existing": {"id": "string"}}`,
			"existing": `{"id": "string"}`,
			"new":      `{"id": "string", "code": "string"}`,
		}
		require.Equal(t, want, schemaRows(t, db, "source_id_1"))
		require.Equal(t, want, schemaRows(t, db, "source_id_2"))
	})
	t.Run("Table-level row missing a column the parent has", func(t *testing.T) {
		// The reverse drift: a column was added in the warehouse and saved in the parent,
		// but the table-level row lost it. The column is kept, not dropped.
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)

		db, ctx := setupDB(t), context.Background()
		r := repo.NewWHSchemas(db, conf, logger.NOP)

		require.NoError(t, r.Insert(ctx, &model.WHSchema{
			SourceID:        "source_id_1",
			Namespace:       "namespace_1",
			DestinationID:   "destination_id_1",
			DestinationType: "destination_type_1",
			Schema:          model.Schema{"t": {"id": "string", "p_40": "string", "n": "int"}},
			ExpiresAt:       time.Now().Add(time.Hour),
		}))
		_, err := db.ExecContext(ctx, `UPDATE wh_schemas SET schema = '{"id":"string","n":"text"}' WHERE destination_id = 'destination_id_1' AND table_name = 't';`)
		require.NoError(t, err)

		got, err := r.GetForNamespace(ctx, "destination_id_1", "namespace_1")
		require.NoError(t, err)
		require.Equal(t, model.Schema{"t": {"id": "string", "p_40": "string", "n": "text"}}, got.Schema)
		require.Equal(t, map[string]string{
			"":  `{"t": {"n": "text", "id": "string", "p_40": "string"}}`,
			"t": `{"n": "text", "id": "string", "p_40": "string"}`,
		}, schemaRows(t, db, "source_id_1"))
	})
}

// schemaRows returns the schema rows of a source, keyed by table_name (” for the parent),
// normalised by Postgres' jsonb output.
func schemaRows(t *testing.T, db *sqlmiddleware.DB, sourceID string) map[string]string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `SELECT table_name, schema::jsonb::text FROM wh_schemas WHERE source_id = $1;`, sourceID)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := map[string]string{}
	for rows.Next() {
		var tableName, schema string
		require.NoError(t, rows.Scan(&tableName, &schema))
		out[tableName] = schema
	}
	require.NoError(t, rows.Err())
	return out
}

func TestWHSchemasRepo_GetDestinationNamespaces(t *testing.T) {
	destinationID := "test_destination_id"
	now := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)

	db, ctx := setupDB(t), context.Background()
	r := repo.NewWHSchemas(db, config.New(), logger.NOP, repo.WithNow(func() time.Time {
		return now
	}))
	updatedRepo := repo.NewWHSchemas(db, config.New(), logger.NOP, repo.WithNow(func() time.Time {
		return now.Add(time.Hour)
	}))

	initialSchemas := []model.WHSchema{
		{SourceID: "source_1", DestinationID: destinationID, Namespace: "namespace_1"},
		{SourceID: "source_2", DestinationID: destinationID, Namespace: "namespace_2"},
		{SourceID: "source_3", DestinationID: destinationID, Namespace: "namespace_3"},
		{SourceID: "source_4", DestinationID: "destination_id_2", Namespace: "namespace_4"},
	}
	for _, schema := range initialSchemas {
		err := r.Insert(ctx, &schema)
		require.NoError(t, err)
	}

	updatedSchema := model.WHSchema{
		SourceID:      "source_1",
		DestinationID: destinationID,
		Namespace:     "namespace_1_updated",
	}
	err := updatedRepo.Insert(ctx, &updatedSchema)
	require.NoError(t, err)

	t.Run("Existing destination ID", func(t *testing.T) {
		mappings, err := r.GetDestinationNamespaces(ctx, destinationID)
		require.NoError(t, err)
		require.Len(t, mappings, 3, "expected 3 mappings (one per source) but got %d", len(mappings))
		require.Equal(t,
			map[string]string{
				"source_1": "namespace_1_updated",
				"source_2": "namespace_2",
				"source_3": "namespace_3",
			}, lo.SliceToMap(mappings, func(mapping model.NamespaceMapping) (string, string) {
				return mapping.SourceID, mapping.Namespace
			}),
		)
	})

	t.Run("Non-existent destination ID", func(t *testing.T) {
		emptyMappings, err := r.GetDestinationNamespaces(ctx, "non_existent_destination")
		require.NoError(t, err)
		require.Empty(t, emptyMappings)
	})
}
