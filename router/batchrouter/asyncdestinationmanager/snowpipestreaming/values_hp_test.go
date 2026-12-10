package snowpipestreaming

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// sampleDiscards returns n discards with values of every kind an event holds.
func sampleDiscards(n int) []discardInfo {
	values := []any{"text", 12.5, true, nil, map[string]any{"a": []any{1.0, "b"}}, []any{"x", 2.0}, `<tag> & "quoted"`}
	discards := make([]discardInfo, n)
	for i := range discards {
		discards[i] = discardInfo{
			tableName:   "TRACKS",
			columnName:  "COLUMN_" + strconv.Itoa(i%7),
			columnValue: values[i%len(values)],
			reason:      `incompatible schema conversion from <string> to "int" & more`,
			uuidTS:      "2026-12-10T10:00:00.000Z",
			rowID:       "row-" + strconv.Itoa(i),
			receivedAt:  "2026-12-10T09:59:59.123Z",
		}
	}
	// ids and timestamps are whatever the event held
	discards[1].rowID, discards[1].receivedAt = 42.0, nil
	discards[2].rowID, discards[2].receivedAt = true, map[string]any{"z": 1.0, "a": "<b>"}
	return discards
}

// mapDiscardRows is how discard rows were built before [discardRowHP]: one map from [convertDiscardedInfosToRows], then
// another with provider-cased keys.
func mapDiscardRows(discardInfos []discardInfo) []model.Row {
	rows := convertDiscardedInfosToRows(discardInfos)
	for i, row := range rows {
		cased := make(model.Row, len(row))
		for k, v := range row {
			cased[whutils.ToProviderCase(whutils.SnowpipeStreaming, k)] = v
		}
		rows[i] = cased
	}
	return rows
}

func TestDiscardRowHPOf(t *testing.T) {
	discards := sampleDiscards(21)
	want := mapDiscardRows(discards)
	for _, lib := range []string{jsonrs.StdLib, jsonrs.SonnetLib, jsonrs.JsoniterLib} { // sonnet is the default
		t.Run(lib, func(t *testing.T) {
			json := jsonrs.NewWithLibrary(lib)
			for i, discard := range discards {
				wantRow, err := json.Marshal(want[i])
				require.NoError(t, err)
				row, err := json.Marshal(discardRowHPOf(discard))
				require.NoError(t, err)
				require.Equal(t, string(wantRow), string(row), "byte for byte, key order included")
			}
		})
	}
}

func BenchmarkDiscardRows(b *testing.B) {
	discards := sampleDiscards(1000)
	b.ReportAllocs()
	for b.Loop() {
		for _, discard := range discards {
			if _, err := jsonrs.Marshal(discardRowHPOf(discard)); err != nil {
				b.Fatal(err)
			}
		}
	}
}
