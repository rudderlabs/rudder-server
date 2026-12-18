package snowpipestreaming

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/warehouse/slave"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const jsonDataType = "json"

var (
	uuidTSColumn     = whutils.ToProviderCase(whutils.SnowpipeStreaming, "uuid_ts") // set to when the batch was read
	idColumn         = whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")
	receivedAtColumn = whutils.ToProviderCase(whutils.SnowpipeStreaming, "received_at")
)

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

// hpRows keeps events as raw JSON and decodes one at a time, when preparing (only if a value converts) and right
// before chunking: decoded events take several times the memory, and live only while used.
type hpRows struct {
	schema whutils.ModelTableSchema
	uuidTS string // what uuid_ts is set to
	// overrides are filled while preparing the table, then only read by lanes building rows in parallel.
	overrides  map[*hpColumns][]columnOverride
	duplicates int // events whose id an earlier event of the table has
}

func newHPRows(schema whutils.ModelTableSchema, uuidTS string) *hpRows {
	return &hpRows{schema: schema, uuidTS: uuidTS, overrides: make(map[*hpColumns][]columnOverride)}
}

// columnOverride is a column set to uuid_ts, converted to the table's type, or both.
type columnOverride struct {
	column           string
	uuidTS           bool
	convert          bool
	expected, actual string // types in the table and in the event
}

// overridesOf sorts by column, so values convert in the same order whatever the columns' order.
func (r *hpRows) overridesOf(columns *hpColumns) []columnOverride {
	if o, ok := r.overrides[columns]; ok || columns == nil {
		return o
	}
	var overrides []columnOverride
	for _, c := range columns.columns { // sorted by name
		o := columnOverride{column: c.name, uuidTS: c.name == uuidTSColumn}
		if expected, ok := r.schema[c.name]; ok && c.typ != expected {
			o.convert, o.expected, o.actual = true, expected, c.typ
		}
		if o.uuidTS || o.convert {
			overrides = append(overrides, o)
		}
	}
	return overrides
}

type failedConversion struct {
	column   string
	original any
	err      error
}

// decode returns the data as the classic path's decoded event holds it before preparing, and the values that failed to
// convert, nulled. A null or absent value is neither converted nor discarded.
func (r *hpRows) decode(log logger.Logger, e *hpEvent, overrides []columnOverride, reuse map[string]any) (map[string]any, []failedConversion, error) {
	var data map[string]any
	if e.data != nil {
		clear(reuse)
		data = reuse
		if err := jsonrs.Unmarshal(e.data, &data); err != nil {
			return nil, nil, decodeError(e.data, err)
		}
	}
	if len(overrides) == 0 {
		return data, nil, nil
	}
	if data == nil {
		data = make(map[string]any, len(overrides))
	}
	var failed []failedConversion
	for _, o := range overrides {
		if o.uuidTS {
			data[o.column] = r.uuidTS
		}
		original := data[o.column]
		if !o.convert || original == nil {
			continue
		}
		converted, err := slave.HandleSchemaChange(log, o.expected, o.actual, original)
		if err != nil {
			data[o.column] = nil
			failed = append(failed, failedConversion{column: o.column, original: original, err: err})
			continue
		}
		data[o.column] = converted
	}
	return data, failed, nil
}

func (r *hpRows) prepare(data map[string]any) {
	for column, value := range data {
		data[column] = prepareValueHP(value, r.schema[column] == jsonDataType)
	}
}

// Undecodable events have no discards: they are aborted when their table is sent.
func (r *hpRows) prepareEvent(log logger.Logger, e *hpEvent, ids *idSet, tableName, formattedTS string) []discardInfo {
	overrides := r.overridesOf(e.columns)
	if e.columns != nil {
		r.overrides[e.columns] = overrides
	}
	if !slices.ContainsFunc(overrides, func(o columnOverride) bool { return o.convert }) {
		// Nothing to discard: decode only the id.
		if id := gjson.GetBytes(e.data, idColumn); id.Exists() {
			var v any
			if jsonrs.Unmarshal([]byte(id.Raw), &v) == nil {
				r.countID(ids, v)
			}
		}
		return nil
	}
	data, failed, err := r.decode(log, e, overrides, nil)
	if err != nil {
		return nil
	}
	var discards []discardInfo
	for _, f := range failed {
		rowID, idExists := data[idColumn]
		receivedAt, receivedAtExists := data[receivedAtColumn]
		if !idExists || !receivedAtExists {
			continue
		}
		discards = append(discards, discardInfo{
			tableName:   tableName,
			columnName:  f.column,
			columnValue: f.original,
			reason:      f.err.Error(),
			uuidTS:      formattedTS,
			rowID:       rowID,
			receivedAt:  receivedAt,
		})
	}
	if id, ok := data[idColumn]; ok {
		r.countID(ids, id)
	}
	return discards
}

// countID compares the id as the row holds it.
func (r *hpRows) countID(ids *idSet, id any) {
	if ids.seen(prepareValueHP(id, r.schema[idColumn] == jsonDataType)) {
		r.duplicates++
	}
}

// build appends the event's row to dst. reuse, if not nil, is cleared and decoded into: one per lane saves a map per
// event.
func (r *hpRows) build(dst []byte, e *hpEvent, reuse map[string]any) ([]byte, error) {
	data, _, err := r.decode(logger.NOP, e, r.overridesOf(e.columns), reuse) // conversion failures were logged when preparing
	if err != nil {
		return dst, err
	}
	r.prepare(data)
	row, err := jsonrs.Marshal(data)
	if err != nil {
		return dst, fmt.Errorf("encoding: %w", err)
	}
	return append(dst, row...), nil
}

// idSet is [checkForDuplicateIDsInBatch] with typed keys. A JSON id is compared by its text, or not at all when native
// JSON.
type idSet struct {
	strs   map[string]struct{}
	raws   map[string]struct{}
	others map[any]struct{}
}

func newIDSet(n int) *idSet {
	return &idSet{strs: make(map[string]struct{}, n), raws: make(map[string]struct{}), others: make(map[any]struct{})}
}

func (s *idSet) seen(id any) bool {
	switch v := id.(type) {
	case string:
		return seenBefore(s.strs, v)
	case json.RawMessage:
		return seenBefore(s.raws, string(v))
	case nil, float64, bool, json.Number:
		return seenBefore(s.others, id)
	}
	return false
}

func seenBefore[K comparable](set map[K]struct{}, key K) bool {
	if _, ok := set[key]; ok {
		return true
	}
	set[key] = struct{}{}
	return false
}

var errDataNotObject = errors.New("message.data is not a JSON object")

// Names the first column whose value can't be decoded, e.g. a number out of float64's range.
func decodeError(raw []byte, err error) error {
	var fields map[string]json.RawMessage
	if jsonrs.Unmarshal(raw, &fields) != nil {
		return err
	}
	for _, column := range slices.Sorted(maps.Keys(fields)) {
		var v any
		if valueErr := jsonrs.Unmarshal(fields[column], &v); valueErr != nil {
			return fmt.Errorf("decoding the value of %s: %w", column, valueErr)
		}
	}
	return err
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
