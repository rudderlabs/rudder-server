package snowpipestreaming

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/warehouse/slave"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const jsonDataType = "json"

// uuidTSColumn is the column that every event whose columns list it holds the time its batch was read in.
var uuidTSColumn = whutils.ToProviderCase(whutils.SnowpipeStreaming, "uuid_ts")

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
	raw, ok := jsonContainerText([]byte(s))
	return raw, ok
}

// jsonContainerText returns b without its surrounding whitespace if it holds a valid JSON array or object.
func jsonContainerText(b []byte) ([]byte, bool) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil, false
	}
	if !jsonrs.Valid(trimmed) {
		return nil, false
	}
	return trimmed, true
}

// hpRows builds the rows of a table's events, against the table's schema.
//
// A row is built from the event's data as the batch file holds it, rather than from its decoded values, which take
// several times the memory: the processor writes data as JSON marshalled from decoded values, its keys sorted, so a row
// is mostly the data unchanged. The row is, byte for byte, the JSON that decoding the data, setting uuid_ts, converting
// the values of the columns whose type isn't the table's (see [hpRows.discards]), preparing every value (see
// [prepareValueHP]) and marshalling the result returns: keys sorted, each value in its canonical encoding. Only the
// values that this changes are decoded and encoded again; every other value is copied as is.
type hpRows struct {
	schema   whutils.ModelTableSchema
	uuidTS   string // the time the batch was read: what uuid_ts is set to
	uuidJSON []byte // uuidTS as JSON
	// rawEscapesHTML tells whether the JSON library escapes <, > and & as \u003c, \u003e and \u0026 when marshalling
	// a [json.RawMessage], as the standard library and sonnet do, and jsoniter doesn't.
	rawEscapesHTML bool
	// plans are the row plans of the columns of the table's events, which the table's events mostly share. Planned
	// once, while preparing the table, and only read when its lanes build rows in parallel.
	plans map[*hpColumns]*rowPlan
}

// newHPRows returns the builder of the rows of a table of the given schema, of a batch read at uuidTS.
func newHPRows(schema whutils.ModelTableSchema, uuidTS string) *hpRows {
	r := &hpRows{schema: schema, uuidTS: uuidTS, plans: make(map[*hpColumns]*rowPlan)}
	if b, err := jsonrs.Marshal(uuidTS); err == nil { // a string always marshals; otherwise it is marshalled per row
		r.uuidJSON = b
	}
	b, err := jsonrs.Marshal(json.RawMessage(`"<>&"`))
	r.rawEscapesHTML = err == nil && string(b) == `"\u003c\u003e\u0026"`
	return r
}

// rowPlan lists, by name, the columns of the events of the same columns whose value in the row isn't taken from their
// data as is: uuid_ts, which is set to the time the batch was read, and the columns whose type in the events isn't the
// table's, whose values are converted.
type rowPlan struct {
	overrides []columnOverride
	converts  bool // whether any value is converted
}

// columnOverride is a column of a [rowPlan].
type columnOverride struct {
	column   []byte
	isJSON   bool // the table's column is json
	uuidTS   bool // set to the time the batch was read, before it is converted, if it is
	convert  bool
	expected string // the column's type in the table, if converted
	actual   string // the column's type in the event, if converted
}

// plan returns the row plan of the events of the given columns, planned once per columns.
func (r *hpRows) plan(columns *hpColumns) *rowPlan {
	if p, ok := r.plans[columns]; ok {
		return p
	}
	p := r.newPlan(columns)
	r.plans[columns] = p
	return p
}

// plannedFor returns the row plan of the events of the given columns, without recording it: for lanes, which build
// rows in parallel. The plans of the table's events were made while preparing the table.
func (r *hpRows) plannedFor(columns *hpColumns) *rowPlan {
	if p, ok := r.plans[columns]; ok {
		return p
	}
	return r.newPlan(columns)
}

func (r *hpRows) newPlan(columns *hpColumns) *rowPlan {
	p := &rowPlan{}
	if columns == nil {
		return p
	}
	for _, c := range columns.columns {
		column, actual := c.name, c.typ
		o := columnOverride{column: []byte(column), isJSON: r.schema[column] == jsonDataType, uuidTS: column == uuidTSColumn}
		if expected, ok := r.schema[column]; ok && actual != expected {
			o.convert, o.expected, o.actual = true, expected, actual
			p.converts = true
		}
		if o.uuidTS || o.convert {
			p.overrides = append(p.overrides, o)
		}
	}
	slices.SortFunc(p.overrides, func(a, b columnOverride) int { return bytes.Compare(a.column, b.column) })
	return p
}

// member is a field of an event's data: its key, decoded, and the JSON of its key and value as the batch file holds
// them.
type member struct {
	key    []byte
	rawKey []byte
	value  []byte
}

// resolvedValue is the value of a [columnOverride] of an event, once uuid_ts is set and the value converted.
type resolvedValue struct {
	original any   // the value before converting it
	value    any   // the value after converting it: nil if converting it failed
	err      error // why converting the value failed
}

// errDataNotObject is returned for data that isn't a JSON object.
var errDataNotObject = errors.New("message.data is not a JSON object")

// members appends the fields of the event's data to ms, by key, each key once: the last of the fields of the same key,
// as decoding the data into a map keeps.
func members(ms []member, data []byte) ([]member, error) {
	ms, err := parseMembers(ms, data)
	if err != nil {
		return ms, err
	}
	sorted := true
	for i := 1; i < len(ms) && sorted; i++ {
		sorted = bytes.Compare(ms[i-1].key, ms[i].key) < 0
	}
	if sorted {
		return ms, nil
	}
	slices.SortStableFunc(ms, func(a, b member) int { return bytes.Compare(a.key, b.key) })
	// Of the fields of the same key, which are in their order, the last one stays.
	unique := ms[:0]
	for i, m := range ms {
		if i+1 < len(ms) && bytes.Equal(m.key, ms[i+1].key) {
			continue
		}
		unique = append(unique, m)
	}
	return unique, nil
}

// lookup returns the field of the given key among members sorted by key.
func lookup(ms []member, key []byte) (member, bool) {
	i, found := slices.BinarySearchFunc(ms, key, func(m member, key []byte) int { return bytes.Compare(m.key, key) })
	if !found {
		return member{}, false
	}
	return ms[i], true
}

// resolve returns the values of the plan's columns in the event, by column: set to uuid_ts, converted, or as in the
// data, decoded. Values that can't be decoded are returned as an error.
func (r *hpRows) resolve(log logger.Logger, p *rowPlan, ms []member, resolved []resolvedValue) ([]resolvedValue, error) {
	for _, o := range p.overrides {
		var original any
		switch m, ok := lookup(ms, o.column); {
		case o.uuidTS:
			original = r.uuidTS
		case ok:
			if err := jsonrs.Unmarshal(m.value, &original); err != nil {
				return resolved, fmt.Errorf("decoding the value of %s: %w", o.column, err)
			}
		}
		v := resolvedValue{original: original, value: original}
		if o.convert {
			converted, err := slave.HandleSchemaChange(log, o.expected, o.actual, original)
			if err != nil {
				v.value, v.err = nil, err // the value is discarded
			} else {
				v.value = converted
			}
		}
		resolved = append(resolved, v)
	}
	return resolved, nil
}

// discards returns the event's values that don't convert to the type of the table's column, as
// [discardRecordsFromEvent] does on decoded events, but in the order of their columns and with the event's id and
// received_at as converted: decoded events converted their values in no particular order, so a discard had the id or
// received_at of the event either before or after converting them. It also plans the rows of the event's columns.
func (r *hpRows) discards(log logger.Logger, e *hpEvent, tableName, formattedTS string) []discardInfo {
	p := r.plan(e.columns)
	if !p.converts {
		return nil
	}
	ms, err := members(nil, e.data)
	if err != nil {
		return nil // nor can its row be built: the event is aborted when its table is sent
	}
	resolved, err := r.resolve(log, p, ms, nil)
	if err != nil {
		return nil // likewise
	}
	valueOf := func(column string) (any, bool) {
		for i, o := range p.overrides {
			if string(o.column) == column {
				return resolved[i].value, true
			}
		}
		m, ok := lookup(ms, []byte(column))
		if !ok {
			return nil, false
		}
		var v any
		// A value that can't be decoded can't be built into the row either: the event is aborted when its table is sent.
		_ = jsonrs.Unmarshal(m.value, &v)
		return v, true
	}
	var discards []discardInfo
	for i, o := range p.overrides {
		if resolved[i].err == nil {
			continue
		}
		rowID, idExists := valueOf(whutils.ToProviderCase(whutils.SnowpipeStreaming, "id"))
		receivedAt, receivedAtExists := valueOf(whutils.ToProviderCase(whutils.SnowpipeStreaming, "received_at"))
		if !idExists || !receivedAtExists {
			continue
		}
		discards = append(discards, discardInfo{
			tableName:   tableName,
			columnName:  string(o.column),
			columnValue: resolved[i].original,
			reason:      resolved[i].err.Error(),
			uuidTS:      formattedTS,
			rowID:       rowID,
			receivedAt:  receivedAt,
		})
	}
	return discards
}

// value returns the value that the event's row holds for column, decoded, as the classic path's decoded and prepared
// event holds it, and whether the row has the column.
func (r *hpRows) value(e *hpEvent, column string, ms []member) (any, bool, []member) {
	ms, err := members(ms[:0], e.data)
	if err != nil {
		return nil, false, ms
	}
	isJSON := r.schema[column] == jsonDataType
	p := r.plannedFor(e.columns)
	for _, o := range p.overrides {
		if string(o.column) != column {
			continue
		}
		resolved, err := r.resolve(logger.NOP, &rowPlan{overrides: []columnOverride{o}}, ms, nil)
		if err != nil {
			return nil, false, ms
		}
		return prepareValueHP(resolved[0].value, isJSON), true, ms
	}
	m, ok := lookup(ms, []byte(column))
	if !ok {
		return nil, false, ms
	}
	var v any
	if err := jsonrs.Unmarshal(m.value, &v); err != nil {
		return nil, false, ms
	}
	return prepareValueHP(v, isJSON), true, ms
}

// rowScratch holds the buffers of building rows, reused from one row to the next.
type rowScratch struct {
	members  []member
	resolved []resolvedValue
	text     []byte
}

// build appends the event's row to dst: see [hpRows]. An event whose data can't be decoded has no row.
func (r *hpRows) build(dst []byte, e *hpEvent, s *rowScratch) ([]byte, error) {
	p := r.plannedFor(e.columns)
	if e.data == nil && len(p.overrides) == 0 {
		return append(dst, "null"...), nil // what marshalling the nil map of absent data returns
	}
	var err error
	s.members, err = members(s.members[:0], e.data)
	if err != nil {
		return dst, err
	}
	s.resolved, err = r.resolve(logger.NOP, p, s.members, s.resolved[:0]) // conversion failures were logged when preparing
	if err != nil {
		return dst, err
	}
	dst = append(dst, '{')
	// The data's fields and the plan's columns, both by key, merged.
	ms, overrides := s.members, p.overrides
	for first := true; len(ms) > 0 || len(overrides) > 0; first = false {
		if !first {
			dst = append(dst, ',')
		}
		var order int
		switch {
		case len(ms) == 0:
			order = 1
		case len(overrides) == 0:
			order = -1
		default:
			order = bytes.Compare(ms[0].key, overrides[0].column)
		}
		if order > 0 { // a column of the plan that the data lacks
			o := overrides[0]
			if dst, err = appendKey(dst, o.column, nil); err != nil {
				return dst, err
			}
			if dst, err = r.appendResolved(dst, o, s.resolved[len(p.overrides)-len(overrides)]); err != nil {
				return dst, err
			}
			overrides = overrides[1:]
			continue
		}
		m := ms[0]
		ms = ms[1:]
		if dst, err = appendKey(dst, m.key, m.rawKey); err != nil {
			return dst, err
		}
		if order == 0 {
			o := overrides[0]
			if dst, err = r.appendResolved(dst, o, s.resolved[len(p.overrides)-len(overrides)]); err != nil {
				return dst, err
			}
			overrides = overrides[1:]
			continue
		}
		if dst, s.text, err = r.appendValue(dst, m.value, r.schema[string(m.key)] == jsonDataType, s.text); err != nil {
			return dst, fmt.Errorf("encoding the value of %s: %w", m.key, err)
		}
	}
	return append(dst, '}'), nil
}

// appendKey appends a key and its colon: the JSON of the key as the batch file holds it if it is what marshalling it
// returns, its encoding otherwise.
func appendKey(dst, key, rawKey []byte) ([]byte, error) {
	if rawKey != nil && canonicalString(rawKey) {
		dst = append(dst, rawKey...)
	} else {
		b, err := jsonrs.Marshal(string(key))
		if err != nil {
			return dst, err
		}
		dst = append(dst, b...)
	}
	return append(dst, ':'), nil
}

// appendResolved appends the value of a column of the plan.
func (r *hpRows) appendResolved(dst []byte, o columnOverride, v resolvedValue) ([]byte, error) {
	if o.uuidTS && !o.convert && r.uuidJSON != nil {
		return append(dst, r.uuidJSON...), nil // a timestamp is no JSON array or object, so it stays a string
	}
	b, err := jsonrs.Marshal(prepareValueHP(v.value, o.isJSON))
	if err != nil {
		return dst, fmt.Errorf("encoding the value of %s: %w", o.column, err)
	}
	return append(dst, b...), nil
}

// appendValue appends a value of the data as its row holds it, once prepared (see [prepareValueHP]): copied when its
// JSON is already what marshalling the prepared value returns, which is the case unless preparing changes it or the
// JSON isn't canonical, encoded again otherwise. text is a buffer for decoding strings, which it returns.
func (r *hpRows) appendValue(dst, raw []byte, isJSON bool, text []byte) ([]byte, []byte, error) {
	switch raw[0] {
	case '"':
		if isJSON {
			var decoded bool
			text, decoded = unescape(text[:0], raw)
			if !decoded {
				return slowValue(dst, raw, isJSON, text)
			}
			if container, ok := jsonContainerText(text); ok {
				return r.appendRawJSON(dst, container), text, nil
			}
		}
		if canonicalString(raw) {
			return append(dst, raw...), text, nil
		}
	case '{', '[':
		if end, ok := canonicalValue(raw, 0); ok && end == len(raw) {
			if isJSON {
				return append(dst, raw...), text, nil
			}
			return appendQuoted(dst, raw), text, nil // its JSON text, which is raw
		}
	default:
		if end, ok := canonicalValue(raw, 0); ok && end == len(raw) {
			return append(dst, raw...), text, nil
		}
	}
	return slowValue(dst, raw, isJSON, text)
}

// slowValue appends a value of the data by decoding it, preparing it and encoding it again.
func slowValue(dst, raw []byte, isJSON bool, text []byte) ([]byte, []byte, error) {
	var v any
	if err := jsonrs.Unmarshal(raw, &v); err != nil {
		return dst, text, fmt.Errorf("decoding: %w", err)
	}
	b, err := jsonrs.Marshal(prepareValueHP(v, isJSON))
	if err != nil {
		return dst, text, err
	}
	return append(dst, b...), text, nil
}

// appendRawJSON appends valid JSON as marshalling it as a [json.RawMessage] does: compacted, with, by the standard
// library and sonnet, <, > and & escaped as \u003c, \u003e and \u0026. JSON that is compact, of valid UTF-8 and without
// U+2028 or U+2029, which libraries escape differently, is escaped here; other JSON is left to the JSON library.
func (r *hpRows) appendRawJSON(dst, raw []byte) []byte {
	if escaped, ok := appendHTMLEscaped(dst, raw, r.rawEscapesHTML); ok {
		return escaped
	}
	b, err := jsonrs.Marshal(json.RawMessage(raw))
	if err != nil { // valid JSON always marshals
		return append(dst, raw...)
	}
	return append(dst, b...)
}

// appendHTMLEscaped appends valid JSON, with <, > and & escaped if escapeHTML, and reports whether it could: if the
// JSON has whitespace outside its strings, invalid UTF-8, U+2028 or U+2029, or, unless escapeHTML, <, > or &, it
// returns dst unchanged.
func appendHTMLEscaped(dst, raw []byte, escapeHTML bool) ([]byte, bool) {
	n := len(dst)
	inString := false
	from := 0 // raw[from:i] is yet to be appended
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		var escape string
		switch {
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(raw[i:])
			if (r == utf8.RuneError && size == 1) || r == '\u2028' || r == '\u2029' {
				return dst[:n], false
			}
			i += size - 1
			continue
		case (c == '<' || c == '>' || c == '&') && !escapeHTML:
			return dst[:n], false
		case c == '<':
			escape = `\u003c`
		case c == '>':
			escape = `\u003e`
		case c == '&':
			escape = `\u0026`
		case inString && c == '\\':
			i++ // the escaped character, which can't end the string
			continue
		case c == '"':
			inString = !inString
			continue
		case !inString && (c == ' ' || c == '\t' || c == '\n' || c == '\r'):
			return dst[:n], false
		default:
			continue
		}
		dst = append(dst, raw[from:i]...)
		dst = append(dst, escape...)
		from = i + 1
	}
	return append(dst, raw[from:]...), true
}

// appendQuoted appends canonical JSON as a JSON string: as marshalling its text does, since it holds no character that
// marshalling a string escapes but quotes and backslashes.
func appendQuoted(dst, raw []byte) []byte {
	dst = append(dst, '"')
	for len(raw) > 0 {
		i := bytes.IndexAny(raw, `"\`)
		if i < 0 {
			dst = append(dst, raw...)
			break
		}
		dst = append(dst, raw[:i]...)
		dst = append(dst, '\\', raw[i])
		raw = raw[i+1:]
	}
	return append(dst, '"')
}

// unescape appends the text of a JSON string to dst, and reports whether it could: strings of valid UTF-8 whose \u
// escapes encode no lone surrogate, which libraries decode differently, are decoded here; others are left to the JSON
// library.
func unescape(dst, raw []byte) ([]byte, bool) {
	content := raw[1 : len(raw)-1]
	if !utf8.Valid(content) {
		return dst, false
	}
	for len(content) > 0 {
		i := bytes.IndexByte(content, '\\')
		if i < 0 {
			return append(dst, content...), true
		}
		dst = append(dst, content[:i]...)
		if i+1 >= len(content) {
			return dst, false
		}
		width := 2 // of the escape
		switch c := content[i+1]; c {
		case '"', '\\', '/':
			dst = append(dst, c)
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		case 'u':
			r, ok := hex4(content[i+2:])
			if !ok {
				return dst, false
			}
			width = 6
			if utf16.IsSurrogate(r) {
				low, ok := hex4(bytes.TrimPrefix(content[i+6:], []byte(`\u`)))
				if !ok || !bytes.HasPrefix(content[i+6:], []byte(`\u`)) {
					return dst, false
				}
				if r = utf16.DecodeRune(r, low); r == utf8.RuneError {
					return dst, false
				}
				width = 12
			}
			dst = utf8.AppendRune(dst, r)
		default:
			return dst, false
		}
		content = content[i+width:]
	}
	return dst, true
}

// hex4 decodes the four hex digits b starts with.
func hex4(b []byte) (rune, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var r rune
	for _, c := range b[:4] {
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, false
		}
		r = r<<4 | rune(d)
	}
	return r, true
}

// Canonical JSON is the JSON that marshalling its decoded value returns: no whitespace, objects' keys sorted, each
// once, strings escaped as marshalling escapes them, and numbers as float64s are formatted. The checks below accept
// only JSON they can tell is canonical, and leave the rest to be decoded and encoded again.

// stringByte tells, for each byte, whether it stands for itself in a canonical JSON string. Bytes from 0x80 do if they
// are valid UTF-8, other than U+2028 and U+2029, which marshalling escapes.
var stringByte = func() (t [256]bool) {
	for c := 0x20; c < 0x80; c++ {
		t[c] = true
	}
	for _, c := range []byte{'"', '\\', '<', '>', '&'} {
		t[c] = false
	}
	return t
}()

// canonicalEscape tells, for each character after a backslash but u, whether marshalling escapes so.
var canonicalEscape = [256]bool{'"': true, '\\': true, 'n': true, 'r': true, 't': true}

// canonicalString reports whether a JSON string, quotes included, is canonical.
func canonicalString(raw []byte) bool {
	end, ok := canonicalStringAt(raw, 0)
	return ok && end == len(raw)
}

// canonicalStringAt checks the canonical JSON string at raw[i], and returns where it ends.
func canonicalStringAt(raw []byte, i int) (int, bool) {
	if i >= len(raw) || raw[i] != '"' {
		return 0, false
	}
	for i++; i < len(raw); {
		c := raw[i]
		switch {
		case c == '"':
			return i + 1, true
		case stringByte[c]:
			i++
		case c == '\\':
			if i+1 >= len(raw) {
				return 0, false
			}
			if e := raw[i+1]; e != 'u' {
				if !canonicalEscape[e] {
					return 0, false
				}
				i += 2
				continue
			}
			if i+6 > len(raw) || !canonicalUnicodeEscape(raw[i+2:i+6]) {
				return 0, false
			}
			i += 6
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(raw[i:])
			if (r == utf8.RuneError && size == 1) || r == ' ' || r == ' ' {
				return 0, false
			}
			i += size
		default: // a control character
			return 0, false
		}
	}
	return 0, false
}

// canonicalUnicodeEscape reports whether \u followed by the 4 hex digits is how marshalling escapes a character: the
// control characters without a short escape, <, >, &, U+2028 and U+2029, in lowercase. \b and \f, which libraries
// escape differently, aren't accepted.
func canonicalUnicodeEscape(hex []byte) bool {
	switch string(hex) {
	case "003c", "003e", "0026", "2028", "2029":
		return true
	}
	if hex[0] != '0' || hex[1] != '0' || (hex[2] != '0' && hex[2] != '1') || !isLowerHex(hex[3]) {
		return false
	}
	switch c := (hex[2]-'0')<<4 | hexValue(hex[3]); c {
	case '\b', '\f', '\n', '\r', '\t':
		return false
	}
	return true
}

func isLowerHex(c byte) bool { return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') }

func hexValue(c byte) byte {
	if c <= '9' {
		return c - '0'
	}
	return c - 'a' + 10
}

// canonicalValue checks the canonical JSON value at raw[i], and returns where it ends.
func canonicalValue(raw []byte, i int) (int, bool) {
	if i >= len(raw) {
		return 0, false
	}
	switch raw[i] {
	case '"':
		return canonicalStringAt(raw, i)
	case '{':
		return canonicalObject(raw, i)
	case '[':
		return canonicalArray(raw, i)
	case 't':
		return literalAt(raw, i, "true")
	case 'f':
		return literalAt(raw, i, "false")
	case 'n':
		return literalAt(raw, i, "null")
	default:
		return canonicalNumber(raw, i)
	}
}

func literalAt(raw []byte, i int, literal string) (int, bool) {
	end := i + len(literal)
	if end > len(raw) || string(raw[i:end]) != literal {
		return 0, false
	}
	return end, true
}

func canonicalObject(raw []byte, i int) (int, bool) {
	i++ // {
	if i < len(raw) && raw[i] == '}' {
		return i + 1, true
	}
	var prev []byte
	for {
		end, ok := canonicalStringAt(raw, i)
		if !ok {
			return 0, false
		}
		key := raw[i+1 : end-1]
		// Keys with escapes are compared as decoded: left to the JSON library.
		if bytes.IndexByte(key, '\\') >= 0 || (prev != nil && bytes.Compare(prev, key) >= 0) {
			return 0, false
		}
		prev = key
		if end >= len(raw) || raw[end] != ':' {
			return 0, false
		}
		if i, ok = canonicalValue(raw, end+1); !ok || i >= len(raw) {
			return 0, false
		}
		switch raw[i] {
		case ',':
			i++
		case '}':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

func canonicalArray(raw []byte, i int) (int, bool) {
	i++ // [
	if i < len(raw) && raw[i] == ']' {
		return i + 1, true
	}
	for {
		var ok bool
		if i, ok = canonicalValue(raw, i); !ok || i >= len(raw) {
			return 0, false
		}
		switch raw[i] {
		case ',':
			i++
		case ']':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

// canonicalNumber checks the number at raw[i], and returns where it ends: canonical if it is how marshalling formats
// the float64 that decoding it returns.
func canonicalNumber(raw []byte, i int) (int, bool) {
	end := i
	if end < len(raw) && raw[end] == '-' {
		end++
	}
	digitsStart := end
	for end < len(raw) && raw[end] >= '0' && raw[end] <= '9' {
		end++
	}
	digits := end - digitsStart
	integer := true
	for ; end < len(raw); end++ { // a fraction or an exponent
		if c := raw[end]; (c < '0' || c > '9') && c != '.' && c != 'e' && c != 'E' && c != '+' && c != '-' {
			break
		}
		integer = false
	}
	num := raw[i:end]
	if digits == 0 {
		return 0, false
	}
	// Integers of up to 15 digits are float64s exactly, formatted as they are written, but for a leading zero or -0.
	if integer && digits <= 15 && (raw[digitsStart] != '0' || (digits == 1 && digitsStart == i)) {
		return end, true
	}
	f, err := strconv.ParseFloat(string(num), 64)
	if err != nil {
		return 0, false
	}
	var buf [32]byte
	formatted, ok := appendFloat64(buf[:0], f)
	return end, ok && bytes.Equal(formatted, num)
}

// appendFloat64 formats a float64 as marshalling does, as the shortest decimal that decodes to it, unless marshalling
// writes it in exponent form, as it does very small and very large ones: libraries write exponents differently.
func appendFloat64(dst []byte, f float64) ([]byte, bool) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return dst, false
	}
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		return dst, false
	}
	return strconv.AppendFloat(dst, f, 'f', -1, 64), true
}

// parseMembers appends the fields of the JSON object data to ms, in their order. Absent data has none.
func parseMembers(ms []member, data []byte) ([]member, error) {
	if data == nil {
		return ms, nil
	}
	i := skipSpace(data, 0)
	if i >= len(data) || data[i] != '{' {
		return ms, errDataNotObject
	}
	i = skipSpace(data, i+1)
	if i < len(data) && data[i] == '}' {
		return ms, nil
	}
	for {
		keyEnd, ok := stringEnd(data, i)
		if !ok {
			return ms, errDataNotObject
		}
		rawKey := data[i:keyEnd]
		key, err := decodeKey(rawKey)
		if err != nil {
			return ms, err
		}
		i = skipSpace(data, keyEnd)
		if i >= len(data) || data[i] != ':' {
			return ms, errDataNotObject
		}
		i = skipSpace(data, i+1)
		valueEnd, ok := valueEnd(data, i)
		if !ok {
			return ms, errDataNotObject
		}
		ms = append(ms, member{key: key, rawKey: rawKey, value: data[i:valueEnd]})
		i = skipSpace(data, valueEnd)
		if i >= len(data) {
			return ms, errDataNotObject
		}
		switch data[i] {
		case ',':
			i = skipSpace(data, i+1)
		case '}':
			return ms, nil
		default:
			return ms, errDataNotObject
		}
	}
}

// decodeKey returns the text of a key: the JSON string itself, unless it has escapes or invalid UTF-8, which the JSON
// library decodes.
func decodeKey(rawKey []byte) ([]byte, error) {
	content := rawKey[1 : len(rawKey)-1]
	if bytes.IndexByte(content, '\\') < 0 && utf8.Valid(content) {
		return content, nil
	}
	var key string
	if err := jsonrs.Unmarshal(rawKey, &key); err != nil {
		return nil, fmt.Errorf("decoding key: %w", err)
	}
	return []byte(key), nil
}

func skipSpace(data []byte, i int) int {
	for i < len(data) && (data[i] == ' ' || data[i] == '\t' || data[i] == '\n' || data[i] == '\r') {
		i++
	}
	return i
}

// stringEnd returns where the JSON string at data[i] ends.
func stringEnd(data []byte, i int) (int, bool) {
	if i >= len(data) || data[i] != '"' {
		return 0, false
	}
	for j := i + 1; ; {
		k := bytes.IndexByte(data[j:], '"')
		if k < 0 {
			return 0, false
		}
		q := j + k
		backslashes := 0
		for p := q - 1; p > i && data[p] == '\\'; p-- {
			backslashes++
		}
		if backslashes%2 == 0 {
			return q + 1, true
		}
		j = q + 1
	}
}

// valueEnd returns where the JSON value at data[i] ends.
func valueEnd(data []byte, i int) (int, bool) {
	if i >= len(data) {
		return 0, false
	}
	switch data[i] {
	case '"':
		return stringEnd(data, i)
	case '{', '[':
		depth := 0
		for j := i; j < len(data); j++ {
			switch data[j] {
			case '"':
				end, ok := stringEnd(data, j)
				if !ok {
					return 0, false
				}
				j = end - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return j + 1, true
				}
			}
		}
		return 0, false
	default:
		j := i
	scalar:
		for ; j < len(data); j++ {
			switch data[j] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				break scalar
			}
		}
		return j, j > i
	}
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
