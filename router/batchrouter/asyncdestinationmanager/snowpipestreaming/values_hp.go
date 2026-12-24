package snowpipestreaming

import (
	"encoding/json"
	"fmt"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const jsonDataType = "json"

// A struct rather than a map to save allocations; fields in name order so it marshals like the map.
type discardRowHP struct {
	ColumnName  string `json:"COLUMN_NAME"`
	ColumnValue string `json:"COLUMN_VALUE"`
	Reason      string `json:"REASON"`
	ReceivedAt  any    `json:"RECEIVED_AT"`
	RowID       any    `json:"ROW_ID"`
	TableName   string `json:"TABLE_NAME"`
	UUIDTS      string `json:"UUID_TS"`
}

func prepareValuesHP(e *event, schema whutils.ModelTableSchema) {
	for column, value := range e.Message.Data {
		e.Message.Data[column] = prepareValueHP(value, schema[column] == jsonDataType, e.Message.Metadata.Columns[column] == jsonDataType)
	}
}

// HP doesn't re-parse JSON strings, so json columns get native JSON; others get JSON text as on classic.
func prepareValueHP(value any, isJSON, typedJSON bool) any {
	switch v := value.(type) {
	case []any, map[string]any:
		if isJSON {
			return value
		}
		marshalled, err := jsonrs.Marshal(v)
		if err != nil {
			return nil
		}
		return string(marshalled)
	case string:
		// Only a string the event typed json is JSON text, which classic's SDK parses; classic quotes others, so they stay
		// strings.
		if isJSON && typedJSON && jsonrs.Valid([]byte(v)) {
			return json.RawMessage(v)
		}
	}
	return value
}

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
