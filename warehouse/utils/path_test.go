package warehouseutils_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestSafeJoin(t *testing.T) {
	baseDir := filepath.Join(t.TempDir(), "POSTGRES_dest1")

	valid := []struct {
		name     string
		input    string
		expected string
	}{
		{name: "file", input: "events.json.gz", expected: "events.json.gz"},
		{name: "nested file", input: "logs/2026-01-01/events.json.gz", expected: "logs/2026-01-01/events.json.gz"},
		{name: "leading slash", input: "/logs/events.json.gz", expected: "logs/events.json.gz"},
		{name: "parent segment within base", input: "logs/../events.json.gz", expected: "events.json.gz"},
		{name: "dots in file name", input: "logs/..events..json.gz", expected: "logs/..events..json.gz"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := warehouseutils.SafeJoin(baseDir, tc.input)
			require.NoError(t, err)
			require.Equal(t, filepath.Join(baseDir, tc.expected), got)
		})
	}

	invalid := []struct {
		name  string
		input string
	}{
		{name: "parent", input: "../events.json.gz"},
		{name: "nested parent", input: "logs/../../events.json.gz"},
		{name: "leading slash and parent", input: "/../events.json.gz"},
		{name: "sibling sharing the base name", input: "../POSTGRES_dest12/events.json.gz"},
		{name: "base itself", input: "logs/.."},
		{name: "empty", input: ""},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := warehouseutils.SafeJoin(baseDir, tc.input)
			require.ErrorIs(t, err, warehouseutils.ErrPathOutsideBaseDir)
			require.Empty(t, got)
		})
	}
}
