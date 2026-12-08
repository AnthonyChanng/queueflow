package api

import (
	"context"

	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/store"
)

// RegisterQueueDepth adds the number of jobs in each state, per queue, to reg.
// The counts are read from PostgreSQL at every scrape: they describe the
// database, not this process, so the API reports them once for the deployment
// while each worker reports only its own activity.
//
// Every state is reported for every queue that has a job, zeros included, so a
// series does not disappear when its last job changes state.
func RegisterQueueDepth(reg *metrics.Registry, s *store.Store) {
	reg.GaugeFunc("queueflow_queue_jobs",
		"Jobs in each state, per queue, read from PostgreSQL at scrape time. queued includes jobs scheduled for later.",
		[]string{"queue", "state"},
		func(ctx context.Context) ([]metrics.Sample, error) {
			ctx, cancel := context.WithTimeout(ctx, dbTimeout)
			defer cancel()
			queues, err := s.Stats(ctx)
			if err != nil {
				return nil, err
			}
			samples := make([]metrics.Sample, 0, 5*len(queues))
			for _, q := range queues {
				for state, n := range map[jobs.Status]int64{
					jobs.StatusQueued: q.Queued, jobs.StatusRunning: q.Running, jobs.StatusSucceeded: q.Succeeded,
					jobs.StatusDead: q.Dead, jobs.StatusCancelled: q.Cancelled,
				} {
					samples = append(samples, metrics.Sample{Labels: []string{q.Queue, string(state)}, Value: float64(n)})
				}
			}
			return samples, nil
		})
}
