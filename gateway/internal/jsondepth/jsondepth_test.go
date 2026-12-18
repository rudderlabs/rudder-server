package jsondepth

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExceeds(t *testing.T) {
	nested := func(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }
	tests := []struct {
		name     string
		data     string
		maxDepth int
		exceeds  bool
	}{
		{name: "zero means no limit", data: nested(1000), maxDepth: 0, exceeds: false},
		{name: "negative means no limit", data: nested(1000), maxDepth: -1, exceeds: false},
		{name: "scalar", data: `"a"`, maxDepth: 1, exceeds: false},
		{name: "empty object at the limit", data: `{}`, maxDepth: 1, exceeds: false},
		{name: "arrays at the limit", data: nested(5), maxDepth: 5, exceeds: false},
		{name: "arrays over the limit", data: nested(6), maxDepth: 5, exceeds: true},
		{name: "unclosed arrays over the limit", data: strings.Repeat("[", 6), maxDepth: 5, exceeds: true},
		{name: "objects and arrays at the limit", data: `{"a":[{"b":[1]}]}`, maxDepth: 4, exceeds: false},
		{name: "objects and arrays over the limit", data: `{"a":[{"b":[1]}]}`, maxDepth: 3, exceeds: true},
		{name: "siblings do not add up", data: `[[1],[2],{"a":3}]`, maxDepth: 2, exceeds: false},
		{name: "brackets inside strings do not count", data: `{"a":"[[[[{{{{","[[[[":1}`, maxDepth: 1, exceeds: false},
		{name: "escaped quote does not end a string", data: `{"a":"\"[[[["}`, maxDepth: 1, exceeds: false},
		{name: "escaped backslash before a closing quote", data: `{"a":"\\","b":[[1]]}`, maxDepth: 2, exceeds: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.exceeds, Exceeds([]byte(tc.data), tc.maxDepth))
		})
	}
}
