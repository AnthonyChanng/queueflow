package worker

import (
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/store"
)

// How an attempt this worker ran ended. These are the values of the outcome
// label, so the set is fixed.
const (
	OutcomeSucceeded = "succeeded"
	OutcomeRetried   = "retried"    // failed; the job is queued to run again
	OutcomeDead      = "dead"       // failed with no attempt left, or permanently
	OutcomeReleased  = "released"   // given back at shutdown
	OutcomeLeaseLost = "lease_lost" // the lease was gone, so nothing was recorded
	OutcomeError     = "error"      // the outcome could not be recorded
)

var outcomes = []string{OutcomeSucceeded, OutcomeRetried, OutcomeDead, OutcomeReleased, OutcomeLeaseLost, OutcomeError}

// kindOther is the kind label for a job whose kind is not in the catalog. Kinds
// come from stored jobs, so labelling by the raw value would let stored data
// create series without limit.
const kindOther = "other"

// claimBatchBuckets count jobs per claim. The 0 bucket is the claims that found
// nothing, which is what an idle worker's polling looks like.
var claimBatchBuckets = []float64{0, 1, 2, 5, 10, 25, 50, store.MaxClaimBatch}

// instruments are the worker's metrics. Every label takes values from a fixed
// set: the worker's one queue, the catalog's kinds plus "other", and the
// outcomes above. Job IDs, worker IDs, and error text go to logs, not labels.
type instruments struct {
	queue     string
	kinds     map[string]bool
	processed *metrics.CounterVec   // queue, kind, outcome
	wait      *metrics.Histogram    // this queue
	batch     *metrics.Histogram    // this queue
	duration  *metrics.HistogramVec // queue, kind
	requeued  *metrics.Counter
	killed    *metrics.Counter
}

// newInstruments registers the worker's metrics and creates every series at
// zero. A series that exists from the start can be rated and alerted on before
// its first event, and the number of series never changes afterwards.
func newInstruments(reg *metrics.Registry, queue string, kinds []string) *instruments {
	m := &instruments{
		queue: queue,
		kinds: make(map[string]bool, len(kinds)),
		processed: reg.Counter("queueflow_jobs_processed_total",
			"Job attempts this worker finished, by how they ended. A job that fails twice and then succeeds counts three times.",
			"queue", "kind", "outcome"),
		wait: reg.Histogram("queueflow_job_wait_seconds",
			"Seconds from a job becoming due to a worker claiming it, measured by PostgreSQL's clock. For a job enqueued to run at once this is its enqueue-to-start time.",
			metrics.DurationBuckets, "queue").With(queue),
		batch: reg.Histogram("queueflow_claim_batch_size",
			"Jobs returned by one claim. Claims that found nothing count in the 0 bucket.",
			claimBatchBuckets, "queue").With(queue),
		duration: reg.Histogram("queueflow_handler_duration_seconds",
			"Seconds a handler ran for one attempt, whatever the outcome.",
			metrics.DurationBuckets, "queue", "kind"),
	}
	recovered := reg.Counter("queueflow_leases_recovered_total",
		"Expired leases this worker took back from workers that stopped renewing them, by what happened to the job.",
		"result")
	m.requeued, m.killed = recovered.With("requeued"), recovered.With("dead")
	for _, kind := range append(kinds, kindOther) {
		m.kinds[kind] = true
		for _, outcome := range outcomes {
			m.processed.With(queue, kind, outcome)
		}
		if kind != kindOther { // no handler runs for a kind the catalog lacks
			m.duration.With(queue, kind)
		}
	}
	return m
}

func (m *instruments) kindLabel(kind string) string {
	if m.kinds[kind] && kind != kindOther {
		return kind
	}
	return kindOther
}

func (m *instruments) finished(kind, outcome string) {
	m.processed.With(m.queue, m.kindLabel(kind), outcome).Inc()
}
