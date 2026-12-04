package router

import (
	"math"
	"sync"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/metric"
	kitsync "github.com/rudderlabs/rudder-go-kit/sync"
)

// bufferSizeCalculator is a function that calculates the buffer size for a worker
type bufferSizeCalculator func() int

// newStandardBufferSizeCalculator uses the maximum of number of jobs to batch in a worker and number of jobs per channel
// to calculate the buffer size for a worker
func newStandardBufferSizeCalculator(
	noOfJobsToBatchInAWorker config.ValueLoader[int], // number of jobs that a worker can batch together
	noOfJobsPerChannel int, // number of jobs per channel
) bufferSizeCalculator {
	return func() int {
		m1 := noOfJobsToBatchInAWorker.Load()
		if m1 > noOfJobsPerChannel {
			return m1
		}
		return noOfJobsPerChannel
	}
}

// newDynamicBufferSizeCalculator calculates the buffer size for a worker based on the following algorithm (minimum value returned is 1):
//
//  1. Calculate the average throughput of jobs processed by the work loop per second (workLoopThroughput)
//  2. Calculate the number of jobs that are queried during pickup divided by the number of workers (jobQueryBatchSize / noOfWorkers)
//  3. Use the number of jobs to batch in a worker (noOfJobsToBatchInAWorker)
//  4. Take the maximum of the three metrics above and multiply it by a scaling factor (default: 2.0) to determine the buffer size,
//     which is at least max(1, minBufferSize)
//
// Exceptional case:
//
//   - While throughput is less than 1 (workLoopThroughput < 1), at start or at any later point, the buffer size is max(1, lowThroughputBufferSize),
//     introducing backpressure in the buffer in case of slow processing.
//     A few slots let batching show: with a single slot and slow pickup every batch can hold a single job, leaving the transformer nothing to merge.
//     This does not apply while the worker's recent transforms were batched by the transformer (batching returns true):
//     each batched call costs about the same regardless of how many jobs it carries, so the measured throughput grows with the batch size
//     and a small buffer would keep batches, and thus the throughput, too small to ever reach 1.
func newDynamicBufferSizeCalculator(
	jobQueryBatchSize config.ValueLoader[int], // number of jobs that are queried during pickup
	noOfWorkers int, // number of workers processing jobs
	noOfJobsToBatchInAWorker config.ValueLoader[int], // number of jobs that a worker can batch together
	workLoopThroughput metric.SimpleMovingAverage, // sliding average of work loop throughput
	scalingFactor config.ValueLoader[float64], // scaling factor to scale up the buffer size
	minBufferSize config.ValueLoader[int], // minimum buffer size
	lowThroughputBufferSize config.ValueLoader[int], // buffer size while throughput is less than 1 job per second
	batching func() bool, // whether the worker's recent transforms were batched by the transformer
) bufferSizeCalculator {
	return func() int {
		const one = 1
		m1 := workLoopThroughput.Load() // at least the average throughput of the work loop
		if m1 < 1 && !batching() {      // no throughput yet or less than 1 job per second: apply backpressure with the low-throughput buffer size
			return max(one, lowThroughputBufferSize.Load())
		}
		m2 := float64(jobQueryBatchSize.Load() / noOfWorkers) // at least the average number of jobs per worker during pickup
		m3 := float64(noOfJobsToBatchInAWorker.Load())        // at least equal to the number of jobs to batch in a worker

		return int(
			math.Ceil( // round up
				// calculate the maximum of the three metrics to determine the buffer size
				math.Max(
					math.Max(math.Max(m1, m2), m3)*scalingFactor.Load(), // scale up to provide some buffer
					math.Max(one, float64(minBufferSize.Load())),        // ensure buffer size is at least one or the configured minimum
				)))
	}
}

// newBufferSizeCalculatorSwitcher returns a function that switches between the standard and dynamic calculators based on the
// enableDynamicBufferSizeCalculator flag
func newBufferSizeCalculatorSwitcher(
	enableDynamicBufferSizeCalculator config.ValueLoader[bool],
	jobQueryBatchSize config.ValueLoader[int], // number of jobs that are queried during pickup
	noOfWorkers int, // number of workers processing jobs
	noOfJobsToBatchInAWorker config.ValueLoader[int], // number of jobs that a worker can batch together
	workLoopThroughput metric.SimpleMovingAverage, // sliding average of work loop throughput
	scalingFactor config.ValueLoader[float64], // scaling factor to scale up the buffer size
	noOfJobsPerChannel int, // number of jobs per channel
	minBufferSize config.ValueLoader[int], // minimum buffer size
	lowThroughputBufferSize config.ValueLoader[int], // buffer size while throughput is less than 1 job per second
	batching func() bool, // whether the worker's recent transforms were batched by the transformer
) bufferSizeCalculator {
	new := newDynamicBufferSizeCalculator(
		jobQueryBatchSize,
		noOfWorkers,
		noOfJobsToBatchInAWorker,
		workLoopThroughput,
		scalingFactor,
		minBufferSize,
		lowThroughputBufferSize,
		batching,
	)
	legacy := newStandardBufferSizeCalculator(
		noOfJobsToBatchInAWorker,
		noOfJobsPerChannel,
	)

	return func() int {
		if enableDynamicBufferSizeCalculator.Load() {
			return new()
		}
		return legacy()
	}
}

// batchingByMaxJobsPerCall reports batching while the moving average of the most jobs a transformer call carried per batch is above 1.
// Measuring jobs per call, not router jobs per destination job, keeps single-job error or filtered responses from hiding a batched call.
// Every call carries at least one job, so the average exceeds 1 exactly when a recent batch had a call carrying more than one job.
func batchingByMaxJobsPerCall(maxJobsPerCall metric.SimpleMovingAverage) func() bool {
	return func() bool {
		return maxJobsPerCall.Load() > 1
	}
}

// newSmaHistogram combines a SimpleMovingAverage with a stats.Histogram to periodically record the moving average into the histogram.
func newSmaHistogram(
	slidingAverage metric.SimpleMovingAverage,
	histogram stats.Histogram,
	onceEvery *kitsync.OnceEvery,
) stats.Histogram {
	return &smaHistogram{
		slidingAverage: slidingAverage,
		histogram:      histogram,
		onceEvery:      onceEvery,
	}
}

type smaHistogram struct {
	slidingAverage metric.SimpleMovingAverage
	histogram      stats.Histogram
	onceEvery      *kitsync.OnceEvery
}

func (s *smaHistogram) Observe(v float64) {
	s.slidingAverage.Observe(v)
	s.onceEvery.Do(func() {
		s.histogram.Observe(s.slidingAverage.Load())
	})
}

type Gauge[T any] interface {
	// Gauge sets the gauge to the provided value
	Gauge(value T)
}
type GaugeWithLastValue[T any] interface {
	Gauge[T]
	config.ValueLoader[T]
}

// newGaugeWithLastValue wraps a stats.Gauge and keeps track of the last value set.
func newGaugeWithLastValue[T any](gauge stats.Gauge) GaugeWithLastValue[T] {
	return &gaugeWithLastValue[T]{
		gauge: gauge,
	}
}

type gaugeWithLastValue[T any] struct {
	gauge     stats.Gauge
	mu        sync.RWMutex
	lastValue T
}

func (g *gaugeWithLastValue[T]) Gauge(value T) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lastValue = value
	g.gauge.Gauge(value)
}

func (g *gaugeWithLastValue[T]) Load() T {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.lastValue
}
