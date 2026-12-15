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

// prepareValueHP prepares a value of a column, of json type or not, for the high-performance architecture, after
// discards were detected.
//
// The classic SDK re-parses JSON strings, the high-performance architecture doesn't: a JSON string lands as text in a
// VARIANT column, or wrapped in an ARRAY column (verified). So for json columns, arrays and objects are sent as native
// JSON, and strings holding a JSON array or object are sent as that JSON, unchanged: they are validated rather than
// decoded, so no decoded copy of them is built or re-encoded. For every other column, arrays and objects are sent as
// their JSON text, as the classic path does.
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

// prepareValuesHP prepares an event's values for the high-performance architecture, after discards were detected (see
// [prepareValueHP]).
func prepareValuesHP(e *event, schema whutils.ModelTableSchema) {
	for column, value := range e.Message.Data {
		e.Message.Data[column] = prepareValueHP(value, schema[column] == jsonDataType)
	}
}

// errDataNotObject is returned for data that isn't a JSON object.
var errDataNotObject = errors.New("message.data is not a JSON object")

// decodeData decodes an event's data, a JSON object, into Go values. Data that is valid JSON but holds a value that
// can't be decoded, such as a number out of float64's range, returns an error naming the first such column, by name:
// the event is aborted alone when its table is sent, rather than failing the batch.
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
			return nil, fmt.Errorf("encoding the value of %s: decoding: %w", column, valueErr)
		}
	}
	return nil, err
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
