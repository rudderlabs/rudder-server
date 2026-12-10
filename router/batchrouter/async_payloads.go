package batchrouter

import (
	stdjson "encoding/json"
	"fmt"
	"os"

	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/utils/misc"
)

// asyncPayloads keeps the payloads of a batch's jobs in a local file, so that the jobs don't hold them in memory while
// they wait for their upload and their import. Only reporting reads them back, one sample at a time. A nil
// *asyncPayloads keeps nothing: its jobs hold their own payloads.
type asyncPayloads struct {
	fileName string   // named after the batch's upload file
	file     *os.File // open for writing, while the batch is filling
	size     int64
	spans    map[int64]payloadSpan // job ID -> where its payload is in the file
}

type payloadSpan struct {
	offset, length int64
}

func newAsyncPayloads() *asyncPayloads {
	return &asyncPayloads{spans: map[int64]payloadSpan{}}
}

// add moves the payload of a job to the file
func (p *asyncPayloads) add(job *jobsdb.JobT) error {
	if p == nil {
		return nil
	}
	if p.file == nil {
		var err error
		if p.file, err = os.OpenFile(p.fileName, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err != nil {
			return err
		}
	}
	n, err := p.file.Write(job.EventPayload)
	if err != nil {
		return err
	}
	p.spans[job.JobID] = payloadSpan{offset: p.size, length: int64(n)}
	p.size += int64(n)
	job.EventPayload = nil
	return nil
}

// payload returns the payload of a job, from the file if the job's payload is there
func (p *asyncPayloads) payload(job *jobsdb.JobT) (stdjson.RawMessage, error) {
	if p == nil {
		return job.EventPayload, nil
	}
	span, ok := p.spans[job.JobID]
	if !ok {
		return job.EventPayload, nil
	}
	f, err := os.Open(p.fileName)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	payload := make([]byte, span.length)
	if _, err := f.ReadAt(payload, span.offset); err != nil {
		return nil, fmt.Errorf("reading the payload of job %d: %w", job.JobID, err)
	}
	return payload, nil
}

// close closes the file. Adding a job opens it again.
func (p *asyncPayloads) close() {
	if p != nil && p.file != nil {
		_ = p.file.Close()
		p.file = nil
	}
}

func (p *asyncPayloads) remove() {
	if p != nil {
		p.close()
		misc.RemoveFilePaths(p.fileName)
	}
}
