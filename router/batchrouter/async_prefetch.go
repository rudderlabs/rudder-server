package batchrouter

import (
	"context"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/rruntime"
)

// asyncNext is the next batch of a worker, which a second goroutine fills while the worker's batch is uploaded and
// imported
type asyncNext struct {
	batch  *asyncBatch
	more   bool               // whether the last fetch of the fill found more jobs waiting than the batch could take
	cancel context.CancelFunc // stops the fill before its next read
	done   chan struct{}      // closed when the fill ends
}

// startFill starts to fill the next batch, if prefetch is on for the destination type, the last fetch found more jobs
// waiting than the batch could take, and the breaker is closed. Without such a backlog, the fetch after the batch reads
// the jobs that arrive meanwhile anyway.
func (w *asyncWorker) startFill(uploadInterval time.Duration) {
	if !w.brt.asyncPrefetch.Load() || !w.backlog || !w.cb.IsClosed() {
		return
	}
	ctx, cancel := context.WithCancel(w.ctx)
	next := &asyncNext{batch: w.newBatch(), cancel: cancel, done: make(chan struct{})}
	w.next = next
	rruntime.Go(func() {
		defer close(next.done)
		defer cancel()
		start := time.Now()
		next.more = w.fill(ctx, next.batch, uploadInterval)
		if ctx.Err() == nil { // a thrown-away fill doesn't count
			w.stats.fillTime.Since(start)
		}
	})
}

// fill fetches into a batch as the worker does: again at once only while more jobs are waiting, the pod isn't short of
// memory, and the batch isn't ready. It doesn't wait for new jobs. It returns whether its last fetch found more jobs
// waiting than the batch could take.
func (w *asyncWorker) fill(ctx context.Context, batch *asyncBatch, uploadInterval time.Duration) (more bool) {
	for step := stepMore; step == stepMore && !batch.ready(uploadInterval) && ctx.Err() == nil; {
		if w.beforeFillRead != nil {
			w.beforeFillRead(ctx)
		}
		step, more = w.fetch(ctx, batch)
	}
	return more
}

// discardNext throws the next batch away. Its jobs go back to the status that they had before the fill, as failed, so
// that the next fetch reads them together with the jobs that failed, in job ID order. Like the executing status, this
// status isn't reported and checks no retry limit, so that it uses up no retry and aborts no job.
func (w *asyncWorker) discardNext() {
	next := w.next
	if next == nil {
		return
	}
	w.next = nil
	next.cancel()
	<-next.done
	if next.batch.empty() {
		return
	}
	w.stats.nextThrownAway.Increment()
	w.writeStatuses(lo.Map(next.batch.jobs, func(job *jobsdb.JobT, _ int) *jobsdb.JobStatusT { return retryStatus(job) }))
	next.batch.removeFile()
}

// takeNext makes the next batch the worker's batch, once its fill ends
func (w *asyncWorker) takeNext() {
	next := w.next
	if next == nil {
		return
	}
	w.next = nil
	<-next.done
	if !next.batch.empty() {
		w.stats.nextTaken.Increment()
	}
	w.batch, w.backlog = next.batch, next.more
}

// retryStatus returns the status that a job of a thrown-away batch goes back to: failed, with the attempt count and the
// error response, which holds the first attempt time, that the job had when the fill read it
func retryStatus(job *jobsdb.JobT) *jobsdb.JobStatusT {
	status := executingStatus(job)
	status.JobState, status.AttemptNum, status.ErrorCode = jobsdb.Failed.State, job.LastJobStatus.AttemptNum, job.LastJobStatus.ErrorCode
	if job.LastJobStatus.ErrorResponse != nil { // a job that was never tried has none
		status.ErrorResponse = job.LastJobStatus.ErrorResponse
	}
	return status
}
