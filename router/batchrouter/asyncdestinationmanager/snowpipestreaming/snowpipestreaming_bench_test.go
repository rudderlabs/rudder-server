package snowpipestreaming

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// writeBenchBatch writes a batch file of the events, one job per line, as batchrouter does.
func writeBenchBatch(b *testing.B, events []*event) string {
	b.Helper()
	var buf bytes.Buffer
	for _, e := range events {
		line, err := jsonrs.Marshal(map[string]any{
			"message":  map[string]any{"metadata": map[string]any{"table": e.Message.Metadata.Table, "columns": map[string]string{"ID": "string"}}, "data": e.Message.Data},
			"metadata": map[string]any{"job_id": e.Metadata.JobID},
		})
		if err != nil {
			b.Fatal(err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	path := filepath.Join(b.TempDir(), "batch.json")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		b.Fatal(err)
	}
	return path
}

// BenchmarkReadEvents measures reading a batch file of 50,000 events of about 1 KB, as the high-performance path does.
func BenchmarkReadEvents(b *testing.B) {
	events := realisticTableEvents(50_000, 1, 1)
	path := writeBenchBatch(b, events)
	m := newChunkTestManager(&discardingAPI{}, 0)
	b.ReportAllocs()
	for b.Loop() {
		read, err := m.readBatch(path, len(events))
		if err != nil || len(read) != len(events) {
			b.Fatal(err, len(read))
		}
	}
}
