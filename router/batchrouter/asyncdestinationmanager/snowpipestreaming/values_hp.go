package snowpipestreaming

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const jsonDataType = "json"

// HP doesn't re-parse JSON strings, so json columns get native JSON; others get JSON text as on classic.
func prepareValueHP(value any, isJSON bool) any {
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
		if !isJSON {
			return value
		}
		if raw, ok := rawJSONContainer(v); ok {
			return raw
		}
	}
	return value
}

// Only arrays and objects are parsed: "123" stays a string.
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

func prepareValuesHP(e *event, schema whutils.ModelTableSchema) {
	for column, value := range e.Message.Data {
		e.Message.Data[column] = prepareValueHP(value, schema[column] == jsonDataType)
	}
}

var errDataNotObject = errors.New("message.data is not a JSON object")

// An undecodable value (e.g. out of float64 range) aborts only its event, not the batch.
func decodeData(raw []byte) (map[string]any, error) {
	var data map[string]any
	err := jsonrs.Unmarshal(raw, &data)
	if err == nil {
		return data, nil
	}
	var fields map[string]json.RawMessage
	if jsonrs.Unmarshal(raw, &fields) != nil {
		return nil, err
	}
	for _, column := range slices.Sorted(maps.Keys(fields)) {
		var v any
		if valueErr := jsonrs.Unmarshal(fields[column], &v); valueErr != nil {
			return nil, fmt.Errorf("decoding the value of %s: %w", column, valueErr)
		}
	}
	return nil, err
}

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
