// Package worker runs job handlers. A worker claims due jobs from one queue, runs
// each in its own goroutine, renews each lease while its handler runs, recovers
// leases that other workers let expire, and stops without abandoning a job it
// claimed.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/store"
)

const (
	// dbTimeout bounds each claim, finalization, and recovery statement.
	dbTimeout = 5 * time.Second
	// cancelGrace is how long shutdown waits, after cancelling handlers, for them
	// to return and release their jobs.
	cancelGrace = dbTimeout + time.Second
	// relistenDelay spaces attempts to reopen a failed notification connection.
	relistenDelay = time.Second
)

// Error codes the worker records on attempts.
const (
	CodePanic           = "panic"
	CodeUnsupportedKind = "unsupported_kind"
	CodeInvalidResult   = "invalid_result"
)

// Causes of a handler context's cancellation.
var (
	errLeaseLost = errors.New("the worker lost the job's lease")
	errShutdown  = errors.New("the worker is shutting down")
	errFinished  = errors.New("the handler returned")
)

// Worker claims and runs jobs. Create one with New and start it with Run.
type Worker struct {
	store   *store.Store
	catalog catalog.Catalog
	cfg     Config
	log     *slog.Logger
	metrics *instruments

	slots    chan struct{} // one token per running handler
	wake     chan struct{} // a pending reason to claim now; capacity 1
	running  sync.WaitGroup
	inFlight atomic.Int64
	started  atomic.Bool
}

// New checks cfg and returns a Worker that runs the kinds in c.
func New(s *store.Store, c catalog.Catalog, cfg Config) (*Worker, error) {
	if s == nil {
		return nil, errors.New("worker: nil store")
	}
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	reg := cfg.Metrics
	if reg == nil {
		// Nobody scrapes this one. It keeps the code below free of nil checks.
		reg = metrics.NewRegistry()
	}
	return &Worker{
		store:   s,
		catalog: c,
		cfg:     cfg,
		log:     cfg.Logger.With("worker_id", cfg.WorkerID, "queue", cfg.Queue),
		metrics: newInstruments(reg, cfg.Queue, c.Names()),
		slots:   make(chan struct{}, cfg.Concurrency),
		wake:    make(chan struct{}, 1),
	}, nil
}

// ID returns the worker ID recorded on the attempts this worker runs.
func (w *Worker) ID() string { return w.cfg.WorkerID }

// Run claims and runs jobs until ctx is cancelled, then shuts down:
//
//  1. It stops claiming. A claim already sent finishes, and its jobs run.
//  2. It waits up to DrainTimeout for running handlers to return and finalizes
//     each result as usual.
//  3. It cancels the handlers still running. Each that returns within a short
//     grace period has its job released: due again at once, on another worker.
//
// Run returns nil once every handler has returned. It returns an error if it
// could not start listening, or if a handler ignored cancellation. That job's
// heartbeats have stopped, so its lease expires and another worker recovers it.
func (w *Worker) Run(ctx context.Context) error {
	if !w.started.CompareAndSwap(false, true) {
		return errors.New("worker: Run called twice")
	}
	// Subscribe before the first claim. A job that commits after that claim's
	// snapshot then always sends a notification this worker receives.
	var listener *store.Listener
	if w.cfg.Notify {
		l, err := w.store.Listen(ctx)
		if err != nil {
			return err
		}
		listener = l
	}

	// Handlers do not run under ctx: its cancellation starts a drain, not a cancel.
	handlerCtx, cancelHandlers := context.WithCancelCause(context.Background())
	defer cancelHandlers(errShutdown)
	loopCtx, stopLoops := context.WithCancel(ctx)
	defer stopLoops()
	var loops sync.WaitGroup
	if listener != nil {
		loops.Go(func() { w.listen(loopCtx, listener) })
	}
	loops.Go(func() { w.recoverLoop(loopCtx) })

	w.log.Info("worker started", "concurrency", w.cfg.Concurrency, "batch", w.cfg.BatchSize,
		"lease", w.cfg.Lease.String(), "notify", w.cfg.Notify)
	w.claimLoop(ctx, handlerCtx)
	stopLoops()
	loops.Wait()
	return w.drain(cancelHandlers)
}

func (w *Worker) drain(cancelHandlers context.CancelCauseFunc) error {
	done := make(chan struct{})
	go func() {
		w.running.Wait()
		close(done)
	}()
	w.log.Info("draining", "in_flight", w.inFlight.Load(), "timeout", w.cfg.DrainTimeout.String())
	if waitFor(done, w.cfg.DrainTimeout) {
		w.log.Info("worker stopped")
		return nil
	}
	w.log.Warn("drain timed out; cancelling handlers", "in_flight", w.inFlight.Load())
	cancelHandlers(errShutdown)
	if waitFor(done, cancelGrace) {
		w.log.Info("worker stopped")
		return nil
	}
	n := w.inFlight.Load()
	w.log.Error("handlers ignored cancellation", "in_flight", n)
	return fmt.Errorf("worker: %d handlers ignored cancellation; their leases will expire and another worker will recover the jobs", n)
}

func waitFor(done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// claimLoop claims as many jobs as there are free handler slots, up to the batch
// size. It claims again at once while claims come back full, since more jobs may
// be due. Otherwise it waits for a notification or the poll interval.
func (w *Worker) claimLoop(ctx, handlerCtx context.Context) {
	for {
		n := w.acquire(ctx)
		if n == 0 {
			return
		}
		if ctx.Err() != nil {
			w.releaseSlots(n)
			return
		}
		// This claim sees every job committed before it, so a pending wake-up is
		// already served.
		select {
		case <-w.wake:
		default:
		}
		// The lease starts when PostgreSQL runs the claim, which is after this.
		sent := time.Now()
		claimed, err := w.claim(ctx, n)
		if err == nil && w.cfg.OnClaim != nil {
			w.cfg.OnClaim(time.Since(sent), len(claimed))
		}
		w.releaseSlots(n - len(claimed))
		for _, job := range claimed {
			w.start(handlerCtx, job, sent)
		}
		if err != nil {
			w.log.Error("claim failed", "error", err)
		} else {
			w.metrics.batch.Observe(float64(len(claimed)))
			if len(claimed) == n {
				continue
			}
		}
		if !w.idle(ctx) {
			return
		}
	}
}

// acquire waits for one free handler slot, then takes up to BatchSize in all
// without waiting. It returns 0 if ctx ends first.
func (w *Worker) acquire(ctx context.Context) int {
	select {
	case w.slots <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	n := 1
	for n < w.cfg.BatchSize {
		select {
		case w.slots <- struct{}{}:
			n++
		default:
			return n
		}
	}
	return n
}

func (w *Worker) releaseSlots(n int) {
	for range n {
		<-w.slots
	}
}

// claim is not cancelled by shutdown. A claim interrupted after PostgreSQL ran it
// could commit with no worker to run its jobs, which would then wait for their
// leases to expire.
func (w *Worker) claim(ctx context.Context, n int) ([]store.ClaimedJob, error) {
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dbTimeout)
	defer cancel()
	return w.store.Claim(claimCtx, store.ClaimRequest{
		Queue: w.cfg.Queue, Limit: n, WorkerID: w.cfg.WorkerID, Lease: w.cfg.Lease,
	})
}

// idle waits for a wake-up or the poll interval. It returns false if ctx ends.
func (w *Worker) idle(ctx context.Context) bool {
	t := time.NewTimer(w.cfg.PollInterval)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-w.wake:
		return true
	case <-t.C:
		return true
	}
}

// signal asks the claim loop to claim now. It never blocks: one pending wake-up
// covers any number of notifications.
func (w *Worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// start runs one claimed job in its own goroutine, which owns one slot.
func (w *Worker) start(handlerCtx context.Context, job store.ClaimedJob, claimSent time.Time) {
	w.metrics.wait.Observe(job.Waited.Seconds())
	w.running.Add(1)
	w.inFlight.Add(1)
	go func() {
		defer func() {
			w.inFlight.Add(-1)
			<-w.slots
			w.running.Done()
		}()
		w.execute(handlerCtx, job, claimSent)
	}()
}

// execute runs the handler with a heartbeat, then records the outcome. claimSent
// is when the claim was sent, before PostgreSQL set the lease, so the local
// deadline counted from it is never later than the database's.
func (w *Worker) execute(base context.Context, cj store.ClaimedJob, claimSent time.Time) {
	log := w.log.With("job_id", cj.JobID, "kind", cj.Kind, "attempt", cj.Attempt)
	kind, err := w.catalog.Lookup(cj.Kind)
	if err != nil {
		// The API accepts only cataloged kinds, so this means the API runs a newer
		// catalog than this worker. Deploy workers before the API that accepts a kind.
		w.fail(log, cj, store.Failure{Class: jobs.ErrorPermanent, Code: CodeUnsupportedKind, Summary: err.Error()})
		return
	}

	ctx, cancel := context.WithCancelCause(base)
	defer cancel(errFinished)
	beating := make(chan struct{})
	go func() {
		defer close(beating)
		w.heartbeat(ctx, cancel, cj.Lease, claimSent, log)
	}()
	started := time.Now()
	result, panicked, err := w.call(ctx, kind.Handle, jobs.Job{
		ID: cj.JobID, Kind: cj.Kind, Payload: cj.Payload, Attempt: cj.Attempt, MaxAttempts: cj.MaxAttempts,
	}, log)
	cause := context.Cause(ctx)
	// Stop the heartbeat before finalizing, so the two never race.
	cancel(errFinished)
	<-beating
	elapsed := time.Since(started)
	w.metrics.duration.With(w.cfg.Queue, w.metrics.kindLabel(cj.Kind)).Observe(elapsed.Seconds())
	log = log.With("duration_ms", elapsed.Milliseconds())

	switch {
	case err != nil && errors.Is(cause, errLeaseLost):
		// Another worker may own the job now. Recovery records this attempt.
		log.Warn("handler stopped after the lease was lost", "error", err)
		w.metrics.finished(cj.Kind, OutcomeLeaseLost)
	case panicked:
		w.fail(log, cj, store.Failure{Class: jobs.ErrorRetryable, Code: CodePanic, Summary: err.Error()})
	case err == nil:
		w.complete(log, cj, result)
	case errors.Is(cause, errShutdown):
		w.release(log, cj, err)
	case jobs.IsPermanent(err):
		w.fail(log, cj, store.Failure{Class: jobs.ErrorPermanent, Summary: err.Error()})
	default:
		w.fail(log, cj, store.Failure{Class: jobs.ErrorRetryable, Summary: err.Error()})
	}
}

// call runs a handler, turning a panic into an error so one bad job cannot crash
// the worker and every other job it is running.
func (w *Worker) call(ctx context.Context, h jobs.Handler, job jobs.Job, log *slog.Logger) (result json.RawMessage, panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("handler panicked", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			result, panicked, err = nil, true, fmt.Errorf("panic: %v", r)
		}
	}()
	result, err = h(ctx, job)
	return result, false, err
}

// heartbeat renews the lease every Lease/3 until ctx ends. It cancels the handler
// with errLeaseLost when PostgreSQL reports the lease lost, or when the local
// deadline passes without a successful renewal. That deadline is conservative:
// a renewal sets expiry from the database's clock when it runs, which is after
// this process sent it.
func (w *Worker) heartbeat(ctx context.Context, stop context.CancelCauseFunc, lease store.Lease, claimSent time.Time, log *slog.Logger) {
	interval := w.cfg.Lease / 3
	deadline := claimSent.Add(w.cfg.Lease)
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if !time.Now().Before(deadline) {
			log.Warn("no successful heartbeat before the lease deadline; cancelling the handler")
			stop(errLeaseLost)
			return
		}
		// A heartbeat is not cut short when the handler returns. Finalization waits
		// for it, so they never run at once.
		sent := time.Now()
		beatCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(interval, time.Until(deadline)))
		_, err := w.store.Heartbeat(beatCtx, lease, w.cfg.Lease)
		cancel()
		next := interval
		switch {
		case err == nil:
			deadline = sent.Add(w.cfg.Lease)
		case errors.Is(err, store.ErrLeaseLost):
			log.Warn("lease lost; cancelling the handler")
			stop(errLeaseLost)
			return
		default:
			log.Warn("heartbeat failed; retrying", "error", err)
			next = interval / 4
		}
		timer.Reset(min(next, time.Until(deadline)))
	}
}

func finalizeContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), dbTimeout)
}

func (w *Worker) complete(log *slog.Logger, cj store.ClaimedJob, result json.RawMessage) {
	ctx, cancel := finalizeContext()
	defer cancel()
	err := w.store.Complete(ctx, cj.Lease, result)
	if errors.Is(err, store.ErrInvalidResult) {
		w.fail(log, cj, store.Failure{Class: jobs.ErrorPermanent, Code: CodeInvalidResult, Summary: err.Error()})
		return
	}
	if w.finalizeErr(log, cj, err) {
		// One line per finished attempt, at the level failures use, so a job can be
		// followed through the log from its first attempt to its last.
		log.Info("job succeeded")
		w.metrics.finished(cj.Kind, OutcomeSucceeded)
	}
}

func (w *Worker) fail(log *slog.Logger, cj store.ClaimedJob, failure store.Failure) {
	ctx, cancel := finalizeContext()
	defer cancel()
	status, err := w.store.Fail(ctx, cj.Lease, failure)
	if w.finalizeErr(log, cj, err) {
		level, outcome := slog.LevelInfo, OutcomeRetried
		if status == jobs.StatusDead {
			level, outcome = slog.LevelWarn, OutcomeDead
		}
		log.Log(ctx, level, "attempt failed", "status", status, "class", failure.Class, "code", failure.Code, "error", failure.Summary)
		w.metrics.finished(cj.Kind, outcome)
	}
}

func (w *Worker) release(log *slog.Logger, cj store.ClaimedJob, handlerErr error) {
	ctx, cancel := finalizeContext()
	defer cancel()
	status, err := w.store.Release(ctx, cj.Lease, "stopped by worker shutdown: "+handlerErr.Error())
	if w.finalizeErr(log, cj, err) {
		log.Info("released job at shutdown", "status", status)
		w.metrics.finished(cj.Kind, OutcomeReleased)
	}
}

// finalizeErr logs and counts a finalization error and reports whether there was
// none. After any error the job stays running until its lease expires and
// recovery takes it, so the job runs again: the at-least-once case handlers must
// tolerate.
func (w *Worker) finalizeErr(log *slog.Logger, cj store.ClaimedJob, err error) bool {
	switch {
	case err == nil:
		return true
	case errors.Is(err, store.ErrLeaseLost):
		log.Warn("lease lost before the outcome was recorded; another attempt will run", "error", err)
		w.metrics.finished(cj.Kind, OutcomeLeaseLost)
	default:
		log.Error("could not record the outcome; the job will be retried after its lease expires", "error", err)
		w.metrics.finished(cj.Kind, OutcomeError)
	}
	return false
}

// listen turns notifications for this worker's queue into wake-ups. If the
// connection fails, it reconnects and wakes the claim loop once, because any
// notification sent in between is lost.
func (w *Worker) listen(ctx context.Context, l *store.Listener) {
	defer func() {
		if l != nil {
			l.Close()
		}
	}()
	for {
		queue, err := l.Wait(ctx)
		if err == nil {
			if queue == w.cfg.Queue {
				w.signal()
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		w.log.Warn("notification connection failed; reconnecting", "error", err)
		l.Close()
		l = nil
		for l == nil {
			if !sleep(ctx, relistenDelay) {
				return
			}
			if l, err = w.store.Listen(ctx); err != nil {
				w.log.Warn("could not reopen the notification connection", "error", err)
			}
		}
		w.signal()
	}
}

// recoverLoop returns expired leases to the queue, repeating at once while
// batches come back full. Every worker runs it, for every queue in the schema.
func (w *Worker) recoverLoop(ctx context.Context) {
	for {
		for {
			recoverCtx, cancel := context.WithTimeout(ctx, dbTimeout)
			r, err := w.store.RecoverExpired(recoverCtx, w.cfg.ReapBatch)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					w.log.Error("lease recovery failed", "error", err)
				}
				break
			}
			if r.Total() > 0 {
				w.log.Info("recovered expired leases", "requeued", r.Requeued, "dead", r.Killed)
				w.metrics.requeued.Add(uint64(r.Requeued))
				w.metrics.killed.Add(uint64(r.Killed))
				w.signal()
			}
			if r.Total() < w.cfg.ReapBatch {
				break
			}
		}
		if !sleep(ctx, w.cfg.ReapInterval) {
			return
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
