package snowpipestreaming

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/testhelper"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

// icebergExternalVolumeEnv names the external volume the test role may create Iceberg tables on.
const icebergExternalVolumeEnv = "SNOWPIPE_STREAMING_ICEBERG_EXTERNAL_VOLUME"

// TestManagerV2IcebergIntegration loads Snowflake-managed Iceberg tables on the high-performance path, on v2 and on v3
// tables. Iceberg tables store json values in varchar columns, so JSON lands as text.
func TestManagerV2IcebergIntegration(t *testing.T) {
	t.Run("v2", func(t *testing.T) { testIcebergTables(t, 2) })
	// Tables are created without ICEBERG_VERSION, so they follow the schema's ICEBERG_VERSION_DEFAULT.
	t.Run("v3", func(t *testing.T) { testIcebergTables(t, 3) })
}

func testIcebergTables(t *testing.T, icebergVersion int) {
	if _, exists := os.LookupEnv(testhelper.TestKeyPairUnencrypted); !exists {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", testhelper.TestKeyPairUnencrypted)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), testhelper.TestKeyPairUnencrypted)
	}
	// The external volume is optional even when integration tests are forced: CI's test account doesn't provide one.
	externalVolume, ok := os.LookupEnv(icebergExternalVolumeEnv)
	if !ok {
		t.Skipf("Skipping %s as %s is not set", t.Name(), icebergExternalVolumeEnv)
	}
	validations.Init()

	creds, err := testhelper.GetSnowpipeTestCredentials(testhelper.TestKeyPairUnencrypted)
	require.NoError(t, err)
	ctx := context.Background()
	namespace := testhelper.RandSchema()

	destination := backendconfigtest.NewDestinationBuilder("SNOWPIPE_STREAMING").
		WithID("hp-ice-"+hex.EncodeToString(randomBytes(4))).
		WithConfigOption("account", creds.Account).
		WithConfigOption("warehouse", creds.Warehouse).
		WithConfigOption("database", creds.Database).
		WithConfigOption("role", creds.Role).
		WithConfigOption("user", creds.User).
		WithConfigOption("useKeyPairAuth", true).
		WithConfigOption("privateKey", creds.PrivateKey).
		WithConfigOption("namespace", namespace).
		WithConfigOption("enableIceberg", true).
		WithConfigOption("externalVolume", externalVolume).
		Build()

	sm := snowflake.New(config.New(), logger.NOP, stats.NOP)
	require.NoError(t, sm.Setup(ctx, whutils.ModelWarehouse{Namespace: namespace, Destination: destination}, whutils.NewNoOpUploader()))
	t.Cleanup(func() { sm.Cleanup(ctx) })
	t.Cleanup(func() {
		_, err := sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, namespace))
		require.NoError(t, err)
	})

	conf := config.New()
	conf.Set("INSTANCE_ID", "hp-ice-0")
	conf.Set("SnowpipeStreaming.maxBufferCapacity", 64*1024*1024)
	conf.Set("SnowpipeStreaming.stuckPipelineThresholdInMinutes", 1)
	live := &hpLive{t: t, ctx: ctx, conf: conf, destination: &destination, namespace: namespace, db: sm.DB.DB}
	if icebergVersion != 2 {
		_, err := sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %q`, namespace))
		require.NoError(t, err)
		_, err = sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`ALTER SCHEMA %q SET ICEBERG_VERSION_DEFAULT = %d`, namespace, icebergVersion))
		require.NoError(t, err)
	}
	m := live.newManager(stats.NOP)

	isIceberg := func(table string) string {
		var v string
		require.NoError(t, live.db.QueryRowContext(ctx,
			`SELECT IS_ICEBERG FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`, namespace, table,
		).Scan(&v))
		return v
	}

	t.Run("tables are created as Iceberg tables and rows are committed, JSON as text", func(t *testing.T) {
		file, jobIDs := writeBatch(t, liveTrack(1, "a"), livePage(2), liveTrack(3, "b"))
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.Empty(t, out.AbortJobIDs, out.AbortReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "YES", isIceberg("TRACKS"))
		require.Equal(t, "YES", isIceberg("PAGES"))
		ddl := live.scalar(`SELECT GET_DDL('TABLE', '%s')`, "TRACKS")
		t.Logf("TRACKS DDL: %s", ddl)
		if icebergVersion == 2 {
			require.NotContains(t, ddl, "ICEBERG_VERSION = 3")
		} else {
			require.Contains(t, ddl, fmt.Sprintf("ICEBERG_VERSION = %d", icebergVersion), "the table is created at the schema's Iceberg version")
		}
		require.Equal(t, 2, live.count("TRACKS"))
		require.Equal(t, 1, live.count("PAGES"))
		require.Equal(t, "a", live.scalar(`SELECT PARSE_JSON(CONTEXT):name::string FROM %s WHERE ID = 'id-1'`, "TRACKS"), "JSON is stored as text in a varchar column")
		require.Equal(t, `["x","y"]`, live.scalar(`SELECT TAGS FROM %s WHERE ID = 'id-1'`, "TRACKS"))
		require.Equal(t, "1795514400123", live.scalar(`SELECT DATE_PART(EPOCH_MILLISECOND, RECEIVED_AT) FROM %s WHERE ID = 'id-1'`, "TRACKS"), "microsecond timestamps keep milliseconds, in UTC")
	})

	t.Run("a new column is added to the Iceberg table and lands on the open channel", func(t *testing.T) {
		e := liveTrack(10, "c")
		e.columns["PLAN"] = "string"
		e.data["PLAN"] = "pro"
		e.columns["SEATS"] = "int"
		e.data["SEATS"] = 7
		file, jobIDs := writeBatch(t, e)
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)
		require.Equal(t, "pro", live.scalar(`SELECT PLAN FROM %s WHERE ID = 'id-10'`, "TRACKS"))
		require.Equal(t, "7", live.scalar(`SELECT SEATS FROM %s WHERE ID = 'id-10'`, "TRACKS"))
	})

	t.Run("every type the Iceberg table manager creates round-trips, and nulls land as nulls", func(t *testing.T) {
		e := liveTrack(20, "e")
		e.columns["SCORE"] = "float" // double precision
		e.data["SCORE"] = 1.5
		e.columns["ACTIVE"] = "boolean"
		e.data["ACTIVE"] = true
		e.columns["BIG"] = "int" // number(19,0) on Iceberg tables: events are never typed bigint
		e.data["BIG"] = int64(9999999999)
		e.columns["NOTE"] = "string"
		e.data["NOTE"] = nil
		file, jobIDs := writeBatch(t, e)
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "1.5", live.scalar(`SELECT SCORE FROM %s WHERE ID = 'id-20'`, "TRACKS"))
		require.Equal(t, "true", live.scalar(`SELECT LOWER(TO_VARCHAR(ACTIVE)) FROM %s WHERE ID = 'id-20'`, "TRACKS"))
		require.Equal(t, "9999999999", live.scalar(`SELECT BIG FROM %s WHERE ID = 'id-20'`, "TRACKS"))
		require.Equal(t, "null", live.scalar(`SELECT IFF(NOTE IS NULL, 'null', NOTE) FROM %s WHERE ID = 'id-20'`, "TRACKS"))
	})

	t.Run("an int beyond the 32-bit range lands in the number(19,0) column", func(t *testing.T) {
		wide := liveTrack(21, "f")
		wide.columns["BIG"] = "int"
		wide.data["BIG"] = int64(1795514400123) // a millisecond timestamp sent as a number
		file, jobIDs := writeBatch(t, wide, liveTrack(22, "g"))
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)

		var precision int
		require.NoError(t, live.db.QueryRowContext(ctx,
			`SELECT NUMERIC_PRECISION FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'TRACKS' AND COLUMN_NAME = 'BIG'`, namespace,
		).Scan(&precision))
		require.Equal(t, 19, precision)
		require.Equal(t, "1795514400123", live.scalar(`SELECT BIG FROM %s WHERE ID = 'id-21'`, "TRACKS"))
		require.Equal(t, 1, live.int(`SELECT COUNT(*) FROM %s WHERE ID = 'id-22'`, "TRACKS"))
	})

	t.Run("a value of the wrong type goes to the Iceberg discards table", func(t *testing.T) {
		bad := liveTrack(11, "d")
		bad.columns["SEATS"] = "string"
		bad.data["SEATS"] = "many"
		file, jobIDs := writeBatch(t, bad)
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
		importID, infos := importIDOf(t, out)
		require.Len(t, infos, 2, "the table's import and the discards' import")
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "YES", isIceberg("RUDDER_DISCARDS"))
		require.Equal(t, "many", live.scalar(`SELECT COLUMN_VALUE FROM %s WHERE ROW_ID = 'id-11' AND COLUMN_NAME = 'SEATS'`, "RUDDER_DISCARDS"))
		require.Equal(t, "", live.scalar(`SELECT COALESCE(TO_VARCHAR(SEATS), '') FROM %s WHERE ID = 'id-11'`, "TRACKS"))
	})
}
