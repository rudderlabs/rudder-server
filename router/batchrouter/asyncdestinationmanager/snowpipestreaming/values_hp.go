package snowpipestreaming

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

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

// Events stay raw JSON, decoded one at a time while preparing and chunking: decoded, they take several times the memory.
type hpRows struct {
	schema whutils.ModelTableSchema
	uuidTS string // what uuid_ts is set to
	// filled while preparing, then only read, by lanes in parallel
	overrides  map[*hpColumns][]columnOverride
	duplicates int // events whose id an earlier event of the table has
}

// columnOverride is a column set to uuid_ts, converted to the table's type, or both.
type columnOverride struct {
	column           string
	uuidTS           bool
	convert          bool
	expected, actual string // types in the table and in the event
}

type failedConversion struct {
	column   string
	original any
	err      error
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

// idSet is [checkForDuplicateIDsInBatch] with typed keys. A JSON id is compared by its text, or not at all when native
// JSON.
type idSet struct {
	strs   map[string]struct{}
	raws   map[string]struct{}
	others map[any]struct{}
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

func newHPRows(schema whutils.ModelTableSchema, uuidTS string) *hpRows {
	return &hpRows{schema: schema, uuidTS: uuidTS, overrides: make(map[*hpColumns][]columnOverride)}
}

// overridesOf sorts by column, so values convert in the same order whatever the columns' order.
func (r *hpRows) overridesOf(columns *hpColumns) []columnOverride {
	if o, ok := r.overrides[columns]; ok || columns == nil {
		return o
	}
	var overrides []columnOverride
	for _, c := range columns.columns { // sorted by name
		o := columnOverride{column: c.name, uuidTS: c.name == uuidTSColumn}
		// Classic's json conversion quotes values for the SDK to parse; HP sends them natively.
		if expected, ok := r.schema[c.name]; ok && c.typ != expected && expected != jsonDataType {
			o.convert, o.expected, o.actual = true, expected, c.typ
		}
		if o.uuidTS || o.convert {
			overrides = append(overrides, o)
		}
	}
	return overrides
}

// Returns the values that failed to convert, nulled. A null or absent value is neither converted nor discarded.
func (r *hpRows) decode(log logger.Logger, e *hpEvent, overrides []columnOverride, reuse map[string]any) (map[string]any, []failedConversion, error) {
	clear(reuse)
	data := reuse
	if jsonrs.Unmarshal(e.data, &data) != nil {
		return nil, nil, errUndecodableData // not the decoder's error: it quotes the value
	}
	if len(overrides) == 0 {
		return data, nil, nil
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

func (r *hpRows) prepare(data map[string]any, columns *hpColumns) {
	for column, value := range data {
		data[column] = prepareValueHP(value, r.schema[column] == jsonDataType, columns.typeOf(column) == jsonDataType)
	}
}

// Discards come in column order. Undecodable events have none: they are aborted when their table is sent.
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
				r.countID(ids, v, e.columns)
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
		r.countID(ids, id, e.columns)
	}
	return discards
}

// countID compares the id as the row holds it.
func (r *hpRows) countID(ids *idSet, id any, columns *hpColumns) {
	if ids.seen(prepareValueHP(id, r.schema[idColumn] == jsonDataType, columns.typeOf(idColumn) == jsonDataType)) {
		r.duplicates++
	}
}

// reuse, if not nil, is cleared and decoded into: one per lane saves a map per event.
func (r *hpRows) build(dst []byte, e *hpEvent, reuse map[string]any) ([]byte, error) {
	data, _, err := r.decode(logger.NOP, e, r.overridesOf(e.columns), reuse) // conversion failures were logged when preparing
	if err != nil {
		return dst, err
	}
	r.prepare(data, e.columns)
	row, err := jsonrs.Marshal(data)
	if err != nil {
		return dst, fmt.Errorf("encoding: %w", err)
	}
	return append(dst, row...), nil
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

// A value out of range shows only once data is decoded, maybe after appends started: it aborts only its event.
var errUndecodableData = errors.New("message.data can't be decoded")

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
