package snowpipestreaming

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const jsonDataType = "json"

// prepareValuesHP prepares an event's values for the high-performance architecture, after discards were detected.
//
// The classic SDK re-parses JSON strings, the high-performance architecture doesn't: a JSON string lands as text in a
// VARIANT column, or wrapped in an ARRAY column (verified). So for json columns, arrays and objects are sent as native
// JSON, and strings holding a JSON array or object are sent as that JSON, unchanged: they are validated rather than
// decoded, so no decoded copy of them is built or re-encoded. For every other column, arrays and objects are sent as
// their JSON text, as the classic path does.
func prepareValuesHP(e *event, schema whutils.ModelTableSchema) {
	for column, value := range e.Message.Data {
		switch v := value.(type) {
		case []any, map[string]any:
			if schema[column] == jsonDataType {
				continue
			}
			marshalled, err := jsonrs.Marshal(v)
			if err != nil {
				e.Message.Data[column] = nil
				continue
			}
			e.Message.Data[column] = string(marshalled)
		case string:
			if schema[column] != jsonDataType {
				continue
			}
			if raw, ok := rawJSONContainer(v); ok {
				e.Message.Data[column] = raw
			}
		}
	}
}

// rawJSONContainer returns s as raw JSON if it holds a valid JSON array or object, which marshalling writes as a JSON
// value rather than a string. Scalars stay strings: "123" is a string value.
func rawJSONContainer(s string) (json.RawMessage, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil, false
	}
	raw := []byte(trimmed)
	if !jsonrs.Valid(raw) {
		return nil, false
	}
	return raw, true
}

// discardRowHP is a row of the discards table, as [convertDiscardedInfosToRows] builds it, with the provider-cased column
// names Snowflake matches fields to. A struct rather than a map, so that each discard costs no map: its fields are in
// the order of their names, the order a map's keys are marshalled in, so a row marshals to the same bytes as the map did.
type discardRowHP struct {
	ColumnName  string `json:"COLUMN_NAME"`
	ColumnValue string `json:"COLUMN_VALUE"`
	Reason      string `json:"REASON"`
	ReceivedAt  any    `json:"RECEIVED_AT"`
	RowID       any    `json:"ROW_ID"`
	TableName   string `json:"TABLE_NAME"`
	UUIDTS      string `json:"UUID_TS"`
}

// discardRowHPOf converts a discard to its row.
func discardRowHPOf(info discardInfo) discardRowHP {
	return discardRowHP{
		ColumnName:  info.columnName,
		ColumnValue: fmt.Sprintf("%v", info.columnValue),
		Reason:      info.reason,
		ReceivedAt:  info.receivedAt,
		RowID:       info.rowID,
		TableName:   info.tableName,
		UUIDTS:      info.uuidTS,
	}
}
