// Package bench measures QueueFlow against a real PostgreSQL: how fast workers
// drain a queue, how long a job waits to start, and how long a claim takes. A
// separate chaos run kills worker processes and checks that no job is lost.
// Every run ends by checking that each job ran the number of times it should
// have, because a fast queue that runs a job twice is not a result.
package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/logging"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Kind is the job kind every benchmark job has.
const Kind = "bench.job"

// Connections a worker needs beyond one per handler: its claim loop, its
// listener, and lease recovery. cmd/worker sizes its pool the same way.
const extraConns = 3

type payload struct {
	Seq int `json:"seq"`
	MS  int `json:"ms,omitempty"` // how long the chaos handler sleeps
}

// Config describes one benchmark run.
type Config struct {
	DatabaseURL string
	Label       string // free text copied into the result, to tell experiments apart

	Jobs    int
	Workers int // worker instances, each with its own claim loop and connection pool
	Batch   int // most jobs one claim takes
	// Concurrency is how many handlers one worker runs at once. Zero means Batch,
	// the smallest value that lets a claim fill a whole batch.
	Concurrency int
	HandlerMS   int  // simulated work per job
	Notify      bool // enqueues notify, and workers listen
	// Prefill enqueues every job before the workers start, which measures how
	// fast workers drain a backlog. Without it, jobs are enqueued while workers
	// run, which measures how long a job waits for a worker.
	Prefill   bool
	Enqueuers int     // goroutines calling Enqueue
	Rate      float64 // jobs per second to enqueue without Prefill; 0 means as fast as possible

	Poll  time.Duration // a worker's idle poll interval
	Lease time.Duration
	// SyncCommit, when "on" or "off", sets synchronous_commit for the benchmark's
	// sessions. "off" stops commits waiting for the WAL to reach disk, which shows
	// how much of the time that wait accounts for. It is not a durable setting.
	SyncCommit string
	Timeout    time.Duration
}

func (c Config) withDefaults() Config {
	if c.Concurrency == 0 {
		c.Concurrency = c.Batch
	}
	if c.Enqueuers == 0 {
		c.Enqueuers = 8
	}
	if c.Poll == 0 {
		c.Poll = worker.DefaultPollInterval
	}
	if c.Lease == 0 {
		c.Lease = worker.DefaultLease
	}
	if c.Timeout == 0 {
		c.Timeout = 10 * time.Minute
	}
	return c
}

// describe returns a Result that holds the run's settings and nothing measured.
func (c Config) describe() Result {
	mode := "flow"
	if c.Prefill {
		mode = "drain"
	}
	return Result{
		Mode: mode, Label: c.Label, StartedAt: time.Now().UTC(),
		Jobs: c.Jobs, Workers: c.Workers, Batch: c.Batch, Concurrency: c.Concurrency,
		HandlerMS: c.HandlerMS, Notify: c.Notify, Enqueuers: c.Enqueuers, Rate: c.Rate,
		PollMS: c.Poll.Milliseconds(), LeaseMS: c.Lease.Milliseconds(), SyncCommit: c.SyncCommit,
	}
}

// ErrInvalidConfig identifies a run that cannot be started as described.
var ErrInvalidConfig = errors.New("invalid benchmark settings")

func (c Config) validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidConfig, fmt.Sprintf(format, args...))
	}
	switch {
	case c.Jobs < 1 || c.Jobs > 10_000_000:
		return bad("jobs must be 1 to 10,000,000 (got %d)", c.Jobs)
	case c.Workers < 1 || c.Workers > 256:
		return bad("workers must be 1 to 256 (got %d)", c.Workers)
	case c.Batch < 1 || c.Batch > store.MaxClaimBatch:
		return bad("batch must be 1 to %d (got %d)", store.MaxClaimBatch, c.Batch)
	case c.Concurrency < c.Batch || c.Concurrency > worker.MaxConcurrency:
		// A worker claims only as many jobs as it has free handlers, so a batch
		// larger than the concurrency could never be filled.
		return bad("concurrency must be at least the batch (%d) and at most %d (got %d)", c.Batch, worker.MaxConcurrency, c.Concurrency)
	case c.HandlerMS < 0 || c.HandlerMS > 60_000:
		return bad("handler-ms must be 0 to 60000 (got %d)", c.HandlerMS)
	case c.Enqueuers < 1 || c.Enqueuers > 256:
		return bad("enqueuers must be 1 to 256 (got %d)", c.Enqueuers)
	case c.Rate < 0:
		return bad("rate must not be negative (got %g)", c.Rate)
	case c.Rate > 0 && c.Prefill:
		return bad("rate paces enqueues while workers run, so it cannot be combined with prefill")
	case c.SyncCommit != "" && c.SyncCommit != "on" && c.SyncCommit != "off":
		return bad("sync-commit must be on or off (got %q)", c.SyncCommit)
	case c.Poll <= 0 || c.Lease < worker.MinLease || c.Timeout <= 0:
		return bad("poll and timeout must be positive, and the lease at least %s", worker.MinLease)
	}
	return nil
}

// Claims summarizes the claim calls of one run.
type Claims struct {
	// Calls that returned at least one job, and how long they took. This is the
	// time the worker waited for store.Claim, so it includes the round trip and
	// the commit.
	WithJobs     int     `json:"with_jobs"`
	Latency      Dist    `json:"latency"`
	JobsPerClaim float64 `json:"jobs_per_claim"`
	// Calls that found nothing due: an idle worker polling, or one beaten to the
	// last jobs by another.
	Empty        int  `json:"empty"`
	EmptyLatency Dist `json:"empty_latency"`
}

// Check is the correctness check every run ends with.
type Check struct {
	Jobs      int `json:"jobs"`
	Succeeded int `json:"succeeded"`
	// How many times each job's handler ran, counted by the handler itself and
	// not by the queue's own records.
	NeverRan       int `json:"never_ran"`
	RanOnce        int `json:"ran_once"`
	RanMoreThanOne int `json:"ran_more_than_once"`
	MostRuns       int `json:"most_runs_of_one_job"`
	Attempts       int `json:"attempts"` // attempt rows the queue recorded
	// Attempts that did not succeed and that no recorded kill explains. Without
	// kills, that is every attempt that did not succeed.
	Unexplained int `json:"unexplained_attempts"`
	// Jobs that ran more often than recorded kills explain. Without kills, that
	// is every job that ran more than once.
	UnexplainedRuns int `json:"jobs_with_unexplained_runs"`
}

// Result is everything one run measured. One Result is one line of a results file.
type Result struct {
	Mode      string    `json:"mode"` // drain, flow, or chaos
	Label     string    `json:"label,omitempty"`
	StartedAt time.Time `json:"started_at"`

	Jobs        int     `json:"jobs"`
	Workers     int     `json:"workers"`
	Batch       int     `json:"batch"`
	Concurrency int     `json:"concurrency"`
	HandlerMS   int     `json:"handler_ms"`
	Notify      bool    `json:"notify"`
	Enqueuers   int     `json:"enqueuers"`
	Rate        float64 `json:"rate,omitempty"`
	PollMS      int64   `json:"poll_ms"`
	LeaseMS     int64   `json:"lease_ms"`
	SyncCommit  string  `json:"sync_commit,omitempty"`

	Env Environment `json:"env"`

	// Enqueue is the enqueue phase alone: all of it with Prefill, and the paced
	// or concurrent enqueue otherwise.
	EnqueueSeconds float64 `json:"enqueue_seconds"`
	EnqueuePerSec  float64 `json:"enqueue_per_second"`
	EnqueueLagMS   float64 `json:"enqueue_lag_ms,omitempty"` // how far behind its schedule a paced enqueue fell, at worst

	// Seconds is the measured span, by PostgreSQL's clock. For a drain it runs from
	// the first claim to the last job finishing. Otherwise it runs from the first
	// job's insert to the last job finishing.
	Seconds   float64 `json:"seconds"`
	PerSecond float64 `json:"jobs_per_second"`

	// StartLatency is the time from a job's insert to the claim that started its
	// first attempt, by PostgreSQL's clock. In a drain it is mostly time spent in
	// the backlog.
	StartLatency Dist   `json:"start_latency"`
	Claims       Claims `json:"claims"`

	// Waits says what the benchmark's PostgreSQL sessions were doing while jobs
	// ran, from samples of pg_stat_activity.
	Waits       []WaitShare `json:"waits,omitempty"`
	IdleSamples int         `json:"idle_samples,omitempty"`
	Load        Load        `json:"load"`

	Check Check        `json:"check"`
	Chaos *ChaosResult `json:"chaos,omitempty"`

	// Problems lists why the run failed its check. ClockSteps lists clock jumps
	// seen during the run; a run with any is not a measurement.
	Problems   []string `json:"problems,omitempty"`
	ClockSteps []string `json:"clock_steps,omitempty"`
}

// OK reports whether the run passed its correctness check.
func (r Result) OK() bool { return len(r.Problems) == 0 }

// Valid reports whether the run can be used as a measurement: it passed its
// check, and no clock was stepped while it ran.
func (r Result) Valid() bool { return r.OK() && len(r.ClockSteps) == 0 }

// claimLog collects one worker's claim timings. Only that worker's claim loop
// writes the slices, and they are read after the worker has stopped.
type claimLog struct {
	withJobs []time.Duration
	jobs     int
	empty    []time.Duration
	first    chan struct{} // closed by the worker's first claim
	once     sync.Once
	counting atomic.Bool // false while workers start up, so those claims are left out
}

func (l *claimLog) observe(elapsed time.Duration, jobs int) {
	l.once.Do(func() { close(l.first) })
	if !l.counting.Load() {
		return
	}
	if jobs == 0 {
		l.empty = append(l.empty, elapsed)
		return
	}
	l.withJobs = append(l.withJobs, elapsed)
	l.jobs += jobs
}

// Run executes one benchmark and returns what it measured. The returned error
// is for a run that could not be completed. A run that completed and failed its
// correctness check returns a Result whose OK is false.
func Run(ctx context.Context, cfg Config, progress io.Writer) (Result, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	res := cfg.describe()

	db, err := newScratch(ctx, cfg.DatabaseURL)
	if err != nil {
		return res, err
	}
	defer func() {
		if err := db.drop(); err != nil {
			fmt.Fprintln(progress, "warning:", err)
		}
	}()
	options := ""
	if cfg.SyncCommit != "" {
		options = "-csynchronous_commit=" + cfg.SyncCommit // no space: it would have to survive URL encoding
	}
	workURL := db.url(appWork, options)

	control, err := store.Open(ctx, db.url(appControl, ""))
	if err != nil {
		return res, err
	}
	defer control.Close()
	if res.Env, err = readEnvironment(ctx, control); err != nil {
		return res, err
	}
	if cfg.SyncCommit != "" {
		res.Env.Settings["synchronous_commit"] = cfg.SyncCommit + " (set for the benchmark's sessions)"
	}

	// The handler counts its own runs. The queue's attempt rows are written by the
	// code under test, so they cannot be the only witness that a job ran once.
	runs := make([]atomic.Int32, cfg.Jobs)
	var returned atomic.Int64
	kinds := catalog.New(catalog.Kind{
		Name:     Kind,
		Validate: func(json.RawMessage) error { return nil },
		Handle: func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
			var p payload
			if err := json.Unmarshal(job.Payload, &p); err != nil || p.Seq < 0 || p.Seq >= len(runs) {
				return nil, jobs.Permanent(errors.New("not a payload this benchmark wrote"))
			}
			runs[p.Seq].Add(1)
			defer returned.Add(1)
			if cfg.HandlerMS > 0 {
				t := time.NewTimer(time.Duration(cfg.HandlerMS) * time.Millisecond)
				defer t.Stop()
				select {
				case <-t.C:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, nil
		},
	})

	watch := startWatcher(control, 25*time.Millisecond)
	stopWatch := sync.OnceFunc(func() { res.Waits, res.IdleSamples, res.ClockSteps = watch.finish() })
	defer stopWatch()

	enqueuePool, err := store.OpenSized(ctx, workURL, int32(cfg.Enqueuers))
	if err != nil {
		return res, err
	}
	defer enqueuePool.Close()
	var enqueueOpts []store.Option
	if cfg.Notify {
		enqueueOpts = append(enqueueOpts, store.WithNotify())
	}
	enqueuer, err := store.New(enqueuePool, jobs.DefaultBackoff(), enqueueOpts...)
	if err != nil {
		return res, err
	}
	enqueue := func() error {
		start := time.Now()
		lag, err := enqueueAll(ctx, enqueuer, cfg)
		res.EnqueueSeconds = time.Since(start).Seconds()
		res.EnqueuePerSec = float64(cfg.Jobs) / res.EnqueueSeconds
		res.EnqueueLagMS = float64(lag) / float64(time.Millisecond)
		return err
	}

	if cfg.Prefill {
		fmt.Fprintf(progress, "enqueuing %d jobs...\n", cfg.Jobs)
		if err := enqueue(); err != nil {
			return res, err
		}
	}

	// Workers warn on stderr; a healthy run logs nothing.
	logger, err := logging.New(progress, "warn")
	if err != nil {
		return res, err
	}
	// A drain's work begins when the first worker starts, so its totals are read
	// here. A flow's work begins with the first enqueue, and they are read again
	// below, once the workers are idle and waiting.
	before, err := readCounters(ctx, control)
	if err != nil {
		return res, err
	}
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()
	logs := make([]*claimLog, cfg.Workers)
	pools := make([]*pgxpool.Pool, 0, cfg.Workers)
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()
	workerErrs := make(chan error, cfg.Workers)
	var running sync.WaitGroup
	watch.sampling(cfg.Prefill) // a drain's work starts with the first worker
	for i := range cfg.Workers {
		// One pool per worker, as separate worker processes would have.
		pool, err := store.OpenSized(ctx, workURL, int32(cfg.Concurrency+extraConns))
		if err != nil {
			return res, err
		}
		pools = append(pools, pool)
		s, err := store.New(pool, jobs.DefaultBackoff())
		if err != nil {
			return res, err
		}
		logs[i] = &claimLog{first: make(chan struct{})}
		logs[i].counting.Store(cfg.Prefill) // a drain measures from the first claim
		w, err := worker.New(s, kinds, worker.Config{
			WorkerID: fmt.Sprintf("bench-%d", i), Concurrency: cfg.Concurrency, BatchSize: cfg.Batch,
			Lease: cfg.Lease, PollInterval: cfg.Poll, Notify: cfg.Notify, Logger: logger,
			OnClaim: logs[i].observe,
		})
		if err != nil {
			return res, err
		}
		running.Go(func() {
			if err := w.Run(workerCtx); err != nil {
				workerErrs <- err
			}
		})
	}
	stopAndWait := sync.OnceFunc(func() {
		stopWorkers()
		running.Wait()
	})
	defer stopAndWait()

	if !cfg.Prefill {
		// Every worker has claimed once, so each is listening and idle before the
		// first job arrives. Without this, early jobs would wait for workers to start.
		for _, l := range logs {
			select {
			case <-l.first:
			case err := <-workerErrs:
				return res, fmt.Errorf("a worker stopped before the run began: %w", err)
			case <-ctx.Done():
				return res, fmt.Errorf("workers did not start: %w", ctx.Err())
			}
		}
		// Count claims from here, so the workers' start-up claims are left out.
		for _, l := range logs {
			l.counting.Store(true)
		}
		if before, err = readCounters(ctx, control); err != nil {
			return res, err
		}
	}
	watch.sampling(true)
	fmt.Fprintf(progress, "running %d jobs on %d workers (batch %d, notify %t)...\n", cfg.Jobs, cfg.Workers, cfg.Batch, cfg.Notify)
	if !cfg.Prefill {
		if err := enqueue(); err != nil {
			return res, err
		}
	}
	unfinished := func(ctx context.Context) (queued, running int, err error) {
		err = control.QueryRow(ctx, unfinishedSQL).Scan(&queued, &running)
		return queued, running, err
	}
	if err := waitUntilDone(ctx, unfinished, &returned, cfg.Jobs, workerErrs, stallAfter); err != nil {
		return res, err
	}
	watch.sampling(false)
	after, err := readCounters(ctx, control)
	if err != nil {
		return res, err
	}
	res.Load = loadBetween(before, after, cfg.Jobs)
	stopAndWait()
	stopWatch()

	if err := measure(ctx, control, &res); err != nil {
		return res, err
	}
	res.Claims = summarizeClaims(logs)
	res.Check, res.Problems, err = checkRuns(ctx, control, runs)
	return res, err
}

// enqueueAll inserts cfg.Jobs jobs from cfg.Enqueuers goroutines. With a rate,
// job i is due at start + i/rate, and the worst lateness is returned: a paced
// run that fell behind its schedule did not offer the load it claims.
func enqueueAll(ctx context.Context, s *store.Store, cfg Config) (worstLag time.Duration, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var lag atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range cfg.Enqueuers {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= cfg.Jobs || ctx.Err() != nil {
					return
				}
				if cfg.Rate > 0 {
					due := start.Add(time.Duration(float64(i) / cfg.Rate * float64(time.Second)))
					if wait := time.Until(due); wait > 0 {
						t := time.NewTimer(wait)
						select {
						case <-t.C:
						case <-ctx.Done():
							t.Stop()
							return
						}
					}
					for late := int64(time.Since(due)); ; {
						old := lag.Load()
						if late <= old || lag.CompareAndSwap(old, late) {
							break
						}
					}
				}
				body, _ := json.Marshal(payload{Seq: i})
				if _, err := s.Enqueue(ctx, jobs.Submission{Kind: Kind, Payload: body}); err != nil {
					cancel(fmt.Errorf("enqueue job %d: %w", i, err))
					return
				}
			}
		})
	}
	wg.Wait()
	if cause := context.Cause(ctx); cause != nil {
		return 0, cause
	}
	return time.Duration(lag.Load()), nil
}

// How long the count of finished handler runs may stand still before the
// database is asked whether the run is over anyway.
const stallAfter = 2 * time.Second

// waitUntilDone returns once PostgreSQL has no job left queued or running.
//
// While handlers keep finishing it does not touch the database, so the wait adds
// nothing to the measured work: it asks only once every handler run has returned.
// If the count stops short of the number of jobs for as long as stall, it asks
// anyway, and again after each further stall. A queue with nothing queued or
// running has finished whatever the handlers say, and the check that follows
// reports the jobs that did not run. Without this, a queue that completed a job
// it never ran would hold the run until its timeout.
func waitUntilDone(ctx context.Context, unfinished func(context.Context) (queued, running int, err error),
	returned *atomic.Int64, jobs int, workerErrs <-chan error, stall time.Duration) error {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	last, moved := int64(-1), time.Now()
	for {
		select {
		case err := <-workerErrs:
			return fmt.Errorf("a worker stopped during the run: %w", err)
		case <-ctx.Done():
			final, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			queued, running, _ := unfinished(final)
			cancel()
			return fmt.Errorf("the run did not finish in time: %d of %d handler runs returned, %d jobs queued and %d running in PostgreSQL",
				returned.Load(), jobs, queued, running)
		case <-tick.C:
		}
		n := returned.Load()
		if n != last {
			last, moved = n, time.Now()
		}
		if n < int64(jobs) && time.Since(moved) < stall {
			continue
		}
		queued, running, err := unfinished(ctx)
		if err != nil {
			continue // judged by the deadline above
		}
		if queued+running == 0 {
			return nil
		}
		moved = time.Now()
	}
}

// Both counts read a partial index that holds only the rows in that state.
const unfinishedSQL = `
SELECT (SELECT count(*) FROM jobs WHERE status = 'queued'),
       (SELECT count(*) FROM jobs WHERE status = 'running')`

// measure reads the run's timings from the rows the queue wrote. Every time is
// PostgreSQL's, so no comparison crosses two clocks.
func measure(ctx context.Context, pool *pgxpool.Pool, res *Result) error {
	var quantiles []float64
	var maxLatency, drain, endToEnd float64
	err := pool.QueryRow(ctx, `
		SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
		           ORDER BY extract(epoch FROM a.started_at - j.created_at)::float8),
		       max(extract(epoch FROM a.started_at - j.created_at))::float8,
		       extract(epoch FROM max(j.finished_at) - min(a.started_at))::float8,
		       extract(epoch FROM max(j.finished_at) - min(j.created_at))::float8
		FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.attempt_number = 1`).
		Scan(&quantiles, &maxLatency, &drain, &endToEnd)
	if err != nil {
		return fmt.Errorf("read the run's timings: %w", err)
	}
	if len(quantiles) == 3 {
		res.StartLatency = Dist{P50: quantiles[0] * 1000, P95: quantiles[1] * 1000, P99: quantiles[2] * 1000, Max: maxLatency * 1000}
	}
	res.Seconds = endToEnd
	if res.Mode == "drain" {
		res.Seconds = drain
	}
	if res.Seconds > 0 {
		res.PerSecond = float64(res.Jobs) / res.Seconds
	}
	return nil
}

func summarizeClaims(logs []*claimLog) Claims {
	var withJobs, empty []time.Duration
	jobs := 0
	for _, l := range logs {
		withJobs = append(withJobs, l.withJobs...)
		empty = append(empty, l.empty...)
		jobs += l.jobs
	}
	c := Claims{WithJobs: len(withJobs), Empty: len(empty), Latency: distOf(withJobs), EmptyLatency: distOf(empty)}
	if len(withJobs) > 0 {
		c.JobsPerClaim = float64(jobs) / float64(len(withJobs))
	}
	return c
}

// tally counts jobs by how many times their handlers ran.
func tally(runs []int) Check {
	c := Check{Jobs: len(runs)}
	for _, n := range runs {
		switch {
		case n == 0:
			c.NeverRan++
		case n == 1:
			c.RanOnce++
		default:
			c.RanMoreThanOne++
		}
		c.MostRuns = max(c.MostRuns, n)
	}
	c.UnexplainedRuns = c.RanMoreThanOne
	return c
}

// problems lists what is wrong with a run in which no worker was killed: every
// job must have run exactly once, in one attempt, and succeeded. stored is how
// many rows the jobs table holds.
func (c Check) problems(stored int) []string {
	var problems []string
	add := func(n int, format string) {
		if n != 0 {
			problems = append(problems, fmt.Sprintf(format, n))
		}
	}
	if stored != c.Jobs {
		problems = append(problems, fmt.Sprintf("the jobs table holds %d rows, and %d jobs were enqueued", stored, c.Jobs))
	}
	add(c.NeverRan, "%d jobs never ran")
	add(c.UnexplainedRuns, "%d jobs ran more than once, and no worker was killed")
	add(c.Jobs-c.Succeeded, "%d jobs did not end as succeeded")
	if c.Attempts != c.Jobs {
		problems = append(problems, fmt.Sprintf("the queue recorded %d attempts for %d jobs", c.Attempts, c.Jobs))
	}
	add(c.Unexplained, "%d attempts did not succeed")
	return problems
}

// checkRuns compares how often each handler ran with what the queue recorded.
func checkRuns(ctx context.Context, pool *pgxpool.Pool, runs []atomic.Int32) (Check, []string, error) {
	counts := make([]int, len(runs))
	for i := range runs {
		counts[i] = int(runs[i].Load())
	}
	c := tally(counts)
	var stored int
	err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM jobs),
		       (SELECT count(*) FROM jobs WHERE status = 'succeeded'),
		       (SELECT count(*) FROM job_attempts),
		       (SELECT count(*) FROM job_attempts WHERE status <> 'succeeded')`).
		Scan(&stored, &c.Succeeded, &c.Attempts, &c.Unexplained)
	if err != nil {
		return c, nil, fmt.Errorf("check the run: %w", err)
	}
	return c, c.problems(stored), nil
}
