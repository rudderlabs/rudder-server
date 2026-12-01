package snowpipestreaming

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

func TestRawJSONContainer(t *testing.T) {
	for _, c := range []struct {
		name, in, want string
		ok             bool
	}{
		{name: "object", in: `{"a":{"b":[1,"x",null]}}`, want: `{"a":{"b":[1,"x",null]}}`, ok: true},
		{name: "array", in: `[1,{"k":"v"}]`, want: `[1,{"k":"v"}]`, ok: true},
		{name: "surrounding whitespace is trimmed", in: " \n{\"a\":1} \t", want: `{"a":1}`, ok: true},
		{name: "empty object", in: `{}`, want: `{}`, ok: true},
		{name: "invalid JSON stays a string", in: `{"a":`, ok: false},
		{name: "trailing data stays a string", in: `{"a":1} x`, ok: false},
		{name: "scalar number stays a string", in: `123`, ok: false},
		{name: "scalar string stays a string", in: `"x"`, ok: false},
		{name: "empty", in: `   `, ok: false},
	} {
		t.Run(c.name, func(t *testing.T) {
			raw, ok := rawJSONContainer(c.in)
			require.Equal(t, c.ok, ok)
			if ok {
				require.Equal(t, c.want, string(raw))
			}
		})
	}
}

// TestRawJSONContainerMarshalsAsJSON checks that every jsonrs library, which config selects, writes raw JSON as a JSON
// value equal to what decoding and re-encoding the string produced before, rather than as a string.
func TestRawJSONContainerMarshalsAsJSON(t *testing.T) {
	const in = `{"eventProperties":{"amount":12.5,"items":[{"sku":"a","qty":2}],"nested":{"ok":true,"none":null},"text":"q\"uote é"}}`
	raw, ok := rawJSONContainer(in)
	require.True(t, ok)
	var decoded any
	require.NoError(t, jsonrs.Unmarshal([]byte(in), &decoded))

	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.JsoniterLib, jsonrs.StdLib} {
		t.Run(lib, func(t *testing.T) {
			j := jsonrs.NewWithLibrary(lib)
			viaRaw, err := j.Marshal(map[string]any{"EVENT_PROPERTIES": raw, "ID": "id-1"})
			require.NoError(t, err)
			viaDecoded, err := j.Marshal(map[string]any{"EVENT_PROPERTIES": decoded, "ID": "id-1"})
			require.NoError(t, err)
			require.JSONEq(t, string(viaDecoded), string(viaRaw))

			var row map[string]any
			require.NoError(t, json.Unmarshal(viaRaw, &row)) //nolint:forbidigo // decode with the standard library, independently of jsonrs
			require.IsType(t, map[string]any{}, row["EVENT_PROPERTIES"], "sent as a JSON object, not a string")
		})
	}
}
