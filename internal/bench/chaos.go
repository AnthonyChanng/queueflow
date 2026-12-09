package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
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

// ChaosConfig describes one chaos run: worker processes run a backlog of jobs
// while one of them is killed at random intervals and started again.
type ChaosConfig struct {
	DatabaseURL string
	Label       string
	// WorkerCommand starts one worker process: the program and its leading
	// arguments. The settings below are passed as further arguments.
	WorkerCommand []string

	Jobs        int
	Workers     int // worker processes
	Concurrency int // handlers per process
	MinMS       int // each job's handler sleeps a time picked between these two
	MaxMS       int
	KillMin     time.Duration // a random worker is killed after a wait picked between these two
	KillMax     time.Duration
	Lease       time.Duration
	Poll        time.Duration
	Reap        time.Duration // how often each worker recovers expired leases
	Enqueuers   int
	Seed        uint64 // for job durations and the kill schedule; 0 picks one
	Timeout     time.Duration
}

func (c ChaosConfig) withDefaults() ChaosConfig {
	if c.Enqueuers == 0 {
		c.Enqueuers = 16
	}
	if c.Timeout == 0 {
		c.Timeout = 30 * time.Minute
	}
	if c.Seed == 0 {
		c.Seed = rand.Uint64()
	}
	return c
}

func (c ChaosConfig) validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidConfig, fmt.Sprintf(format, args...))
	}
	switch {
	case len(c.WorkerCommand) == 0:
		return bad("no worker command")
	case c.Jobs < 1 || c.Jobs > 10_000_000:
		return bad("jobs must be 1 to 10,000,000 (got %d)", c.Jobs)
	case c.Workers < 2 || c.Workers > 64:
		// With one worker nothing would recover the killed worker's jobs until it
		// was back, which measures the restart and not recovery.
		return bad("workers must be 2 to 64 (got %d)", c.Workers)
	case c.Concurrency < 1 || c.Concurrency > store.MaxClaimBatch:
		return bad("concurrency must be 1 to %d (got %d)", store.MaxClaimBatch, c.Concurrency)
	case c.MinMS < 0 || c.MaxMS < c.MinMS || c.MaxMS > 60_000:
		return bad("handler times must satisfy 0 <= min <= max <= 60000 ms (got %d and %d)", c.MinMS, c.MaxMS)
	case c.KillMin <= 0 || c.KillMax < c.KillMin:
		return bad("kill intervals must satisfy 0 < min <= max (got %s and %s)", c.KillMin, c.KillMax)
	case c.Lease < worker.MinLease || c.Poll <= 0 || c.Reap <= 0:
		return bad("the lease must be at least %s, and the poll and recovery intervals positive", worker.MinLease)
	}
	return nil
}

// describe returns a Result that holds the run's settings and nothing measured.
func (c ChaosConfig) describe() Result {
	return Result{
		Mode: "chaos", Label: c.Label, StartedAt: time.Now().UTC(),
		Jobs: c.Jobs, Workers: c.Workers, Batch: c.Concurrency, Concurrency: c.Concurrency,
		Notify: true, Enqueuers: c.Enqueuers, PollMS: c.Poll.Milliseconds(), LeaseMS: c.Lease.Milliseconds(),
		Chaos: &ChaosResult{
			Seed: c.Seed, ReapMS: c.Reap.Milliseconds(), MinMS: c.MinMS, MaxMS: c.MaxMS,
			KillMinMS: c.KillMin.Milliseconds(), KillMaxMS: c.KillMax.Milliseconds(),
		},
	}
}

// ChaosResult is what a chaos run adds to a Result.
type ChaosResult struct {
	Seed  uint64 `json:"seed"`
	Kills int    `json:"kills"`
	// Attempts that were running on a worker when it was killed. The queue closed
	// each as lease_expired and ran the job again.
	Orphaned int `json:"orphaned_attempts"`
	// Requeue is the time from a kill until recovery put an orphaned job back in
	// the queue. Rerun is the time from the kill until that job's next attempt
	// started. Both use PostgreSQL's clock.
	Requeue Dist `json:"requeue"`
	Rerun   Dist `json:"rerun"`
	// UnexpectedExits counts worker processes that stopped without being killed.
	UnexpectedExits int   `json:"unexpected_exits"`
	ReapMS          int64 `json:"reap_ms"`
	MinMS           int   `json:"handler_min_ms"`
	MaxMS           int   `json:"handler_max_ms"`
	KillMinMS       int64 `json:"kill_min_ms"`
	KillMaxMS       int64 `json:"kill_max_ms"`
}

// The handler writes one row here each time it starts a job. The table is the
// witness of how often each job ran, kept apart from the queue's own records.
// The primary key also rejects a second run of the same attempt.
const chaosTablesSQL = `
CREATE TABLE bench_executions (
    job_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    worker_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, attempt)
);
CREATE TABLE bench_kills (
    worker_id TEXT PRIMARY KEY,
    killed_before TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    killed_after TIMESTAMPTZ
)`

// tail keeps the last bytes a worker process wrote, for the error report.
type tail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - 8<<10; over > 0 {
		t.buf = t.buf[over:]
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(bytes.TrimSpace(t.buf))
}

// process is one worker process in one slot. A killed worker is replaced by a
// new process with a new ID, so every attempt names the exact process that ran it.
type process struct {
	id     string
	cmd    *exec.Cmd
	exited chan struct{}
	stderr *tail
	// expected is set before the controller stops the process itself.
	expected atomic.Bool
}

type chaosRun struct {
	cfg        ChaosConfig
	workURL    string
	control    *pgxpool.Pool
	unexpected atomic.Int64
	lastStderr atomic.Pointer[string]
}

func (r *chaosRun) spawn(slot, generation int) (*process, error) {
	p := &process{id: fmt.Sprintf("w%d-%d", slot, generation), exited: make(chan struct{}), stderr: &tail{}}
	args := append(append([]string{}, r.cfg.WorkerCommand[1:]...),
		"-id", p.id,
		"-concurrency", strconv.Itoa(r.cfg.Concurrency),
		"-lease", r.cfg.Lease.String(), "-poll", r.cfg.Poll.String(), "-reap", r.cfg.Reap.String())
	p.cmd = exec.Command(r.cfg.WorkerCommand[0], args...)
	// The connection string goes in the environment, not the arguments, which
	// other users of the machine can list.
	p.cmd.Env = append(os.Environ(), databaseEnv+"="+r.workURL)
	p.cmd.Stderr = p.stderr
	if err := p.cmd.Start(); err != nil {
		return nil, fmt.Errorf("start worker %s: %w", p.id, err)
	}
	go func() {
		_ = p.cmd.Wait()
		if !p.expected.Load() {
			r.unexpected.Add(1)
			msg := p.id + ": " + p.stderr.String()
			r.lastStderr.Store(&msg)
		}
		close(p.exited)
	}()
	return p, nil
}

// kill records the kill, sends SIGKILL, and waits for the process to be gone.
// killed_before is read before the signal and killed_after once the process has
// exited, so the kill happened between the two by PostgreSQL's clock.
func (r *chaosRun) kill(ctx context.Context, p *process) error {
	if _, err := r.control.Exec(ctx, `INSERT INTO bench_kills (worker_id) VALUES ($1)`, p.id); err != nil {
		return fmt.Errorf("record the kill of %s: %w", p.id, err)
	}
	p.expected.Store(true)
	if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("kill %s: %w", p.id, err)
	}
	<-p.exited
	if _, err := r.control.Exec(ctx, `UPDATE bench_kills SET killed_after = clock_timestamp() WHERE worker_id = $1`, p.id); err != nil {
		return fmt.Errorf("record the kill of %s: %w", p.id, err)
	}
	return nil
}

// RunChaos enqueues a backlog, runs it on worker processes while killing one at
// random intervals, and checks that every job still succeeded and that every
// repeated run is explained by a kill.
func RunChaos(ctx context.Context, cfg ChaosConfig, progress io.Writer) (Result, error) {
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
	control, err := store.Open(ctx, db.url(appControl, ""))
	if err != nil {
		return res, err
	}
	defer control.Close()
	if res.Env, err = readEnvironment(ctx, control); err != nil {
		return res, err
	}
	if err := CreateChaosTables(ctx, control); err != nil {
		return res, err
	}
	run := &chaosRun{cfg: cfg, workURL: db.url(appWork, ""), control: control}

	// Two generators from one seed: job durations must not depend on how many
	// kills happened to fit in the run.
	durations := rand.New(rand.NewPCG(cfg.Seed, 1))
	schedule := rand.New(rand.NewPCG(cfg.Seed, 2))

	fmt.Fprintf(progress, "enqueuing %d jobs...\n", cfg.Jobs)
	started := time.Now()
	if err := enqueueChaosJobs(ctx, run.workURL, cfg, durations); err != nil {
		return res, err
	}
	res.EnqueueSeconds = time.Since(started).Seconds()
	res.EnqueuePerSec = float64(cfg.Jobs) / res.EnqueueSeconds

	watch := startWatcher(control, 100*time.Millisecond)
	stopWatch := sync.OnceFunc(func() { _, _, res.ClockSteps = watch.finish() })
	defer stopWatch()

	slots := make([]*process, cfg.Workers)
	generations := make([]int, cfg.Workers)
	defer func() { // whatever happens, leave no worker process behind
		for _, p := range slots {
			if p != nil {
				p.expected.Store(true)
				_ = p.cmd.Process.Kill()
				<-p.exited
			}
		}
	}()
	before, err := readCounters(ctx, control)
	if err != nil {
		return res, err
	}
	for i := range slots {
		if slots[i], err = run.spawn(i, 0); err != nil {
			return res, err
		}
	}
	fmt.Fprintf(progress, "running on %d worker processes, killing one every %s to %s...\n", cfg.Workers, cfg.KillMin, cfg.KillMax)

	nextKill := time.NewTimer(between(schedule, cfg.KillMin, cfg.KillMax))
	defer nextKill.Stop()
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			var queued, runningJobs int
			_ = control.QueryRow(context.WithoutCancel(ctx), unfinishedSQL).Scan(&queued, &runningJobs)
			return res, fmt.Errorf("the chaos run did not finish in time: %d jobs queued and %d running", queued, runningJobs)
		case <-nextKill.C:
			slot := schedule.IntN(cfg.Workers)
			if err := run.kill(ctx, slots[slot]); err != nil {
				return res, err
			}
			res.Chaos.Kills++
			generations[slot]++
			if slots[slot], err = run.spawn(slot, generations[slot]); err != nil {
				return res, err
			}
			nextKill.Reset(between(schedule, cfg.KillMin, cfg.KillMax))
		case <-poll.C:
			if n := run.unexpected.Load(); n > 0 {
				return res, fmt.Errorf("%d worker processes stopped without being killed; the last one wrote:\n%s", n, *run.lastStderr.Load())
			}
			var queued, runningJobs int
			if err := control.QueryRow(ctx, unfinishedSQL).Scan(&queued, &runningJobs); err == nil && queued+runningJobs == 0 {
				done = true
			}
		}
	}
	after, err := readCounters(ctx, control)
	if err != nil {
		return res, err
	}
	res.Load = loadBetween(before, after, cfg.Jobs)
	res.Load.ClientCPUSeconds = 0 // the workers are other processes, which this one cannot account for
	// Every job is finished, so the workers have nothing to drain.
	for i, p := range slots {
		p.expected.Store(true)
		_ = p.cmd.Process.Signal(os.Interrupt)
		select {
		case <-p.exited:
		case <-time.After(15 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.exited
		}
		slots[i] = nil
	}
	stopWatch()
	res.Chaos.UnexpectedExits = int(run.unexpected.Load())

	if err := measure(ctx, control, &res); err != nil {
		return res, err
	}
	// A chaos run is a drain: the backlog exists before the workers start.
	var drain float64
	if err := control.QueryRow(ctx, `
		SELECT extract(epoch FROM (SELECT max(finished_at) FROM jobs) - (SELECT min(started_at) FROM job_attempts))::float8`).
		Scan(&drain); err != nil {
		return res, fmt.Errorf("read the run's duration: %w", err)
	}
	res.Seconds, res.PerSecond = drain, float64(cfg.Jobs)/drain
	var recovery Recovery
	if res.Check, recovery, res.Problems, err = CheckChaos(ctx, control); err != nil {
		return res, err
	}
	res.Chaos.Orphaned, res.Chaos.Requeue, res.Chaos.Rerun = recovery.Orphaned, recovery.Requeue, recovery.Rerun
	if n := res.Chaos.UnexpectedExits; n > 0 {
		res.Problems = append(res.Problems, fmt.Sprintf("%d worker processes stopped without being killed", n))
	}
	return res, nil
}

// CreateChaosTables creates, in the session's schema, the two tables a chaos run
// writes besides the queue's own: bench_executions, which the handler writes,
// and bench_kills, which the controller writes.
func CreateChaosTables(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, chaosTablesSQL); err != nil {
		return fmt.Errorf("create the chaos tables: %w", err)
	}
	return nil
}

// Recovery is how the queue recovered the attempts that kills cut short.
type Recovery struct {
	Orphaned int
	Requeue  Dist // kill to the job being queued again
	Rerun    Dist // kill to the job's next attempt starting
}

func between(r *rand.Rand, lo, hi time.Duration) time.Duration {
	if hi == lo {
		return lo
	}
	return lo + time.Duration(r.Int64N(int64(hi-lo)+1))
}

func enqueueChaosJobs(ctx context.Context, url string, cfg ChaosConfig, durations *rand.Rand) error {
	pool, err := store.OpenSized(ctx, url, int32(cfg.Enqueuers))
	if err != nil {
		return err
	}
	defer pool.Close()
	s, err := store.New(pool, jobs.DefaultBackoff())
	if err != nil {
		return err
	}
	// Picked up front, in order, so a seed gives the same jobs on every run.
	sleeps := make([]int, cfg.Jobs)
	for i := range sleeps {
		sleeps[i] = cfg.MinMS + durations.IntN(cfg.MaxMS-cfg.MinMS+1)
	}
	// A job caught by several kills in a row must not run out of attempts: a job
	// that died of kills alone would be a lost job.
	attempts := jobs.MaxAttempts
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range cfg.Enqueuers {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= cfg.Jobs || ctx.Err() != nil {
					return
				}
				body, _ := json.Marshal(payload{Seq: i, MS: sleeps[i]})
				if _, err := s.Enqueue(ctx, jobs.Submission{Kind: Kind, Payload: body, MaxAttempts: &attempts}); err != nil {
					cancel(fmt.Errorf("enqueue job %d: %w", i, err))
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// An attempt that a kill cut short: the queue closed it as lease_expired, its
// worker was killed, it began before that worker was confirmed dead, and it was
// closed after the kill began. An attempt whose lease ran out while its worker
// was still alive does not match, and is not explained by a kill.
const cutShort = `a.status = 'lease_expired' AND k.killed_after IS NOT NULL
	AND a.started_at <= k.killed_after AND a.finished_at >= k.killed_before`

// CheckChaos applies the at-least-once contract to what a chaos run left in the
// session's schema:
//
//   - no job is lost: every job succeeded, and its handler ran at least once;
//   - every attempt that did not succeed is one a kill cut short;
//   - a job ran at most once more than the number of its attempts that kills cut
//     short, and has one succeeded attempt;
//   - every run the handlers recorded is an attempt the queue recorded, on the
//     same worker.
//
// It returns the counts, how recovery went, and one line per broken rule.
func CheckChaos(ctx context.Context, pool *pgxpool.Pool) (Check, Recovery, []string, error) {
	var c Check
	var chaos Recovery
	var unrecorded int
	err := pool.QueryRow(ctx, `
		WITH per_job AS (
		    SELECT j.status,
		           (SELECT count(*) FROM bench_executions e WHERE e.job_id = j.id) AS runs,
		           (SELECT count(*) FROM job_attempts a
		            WHERE a.job_id = j.id AND a.status = 'succeeded') AS succeeded,
		           (SELECT count(*) FROM job_attempts a JOIN bench_kills k ON k.worker_id = a.worker_id
		            WHERE a.job_id = j.id AND `+cutShort+`) AS cut_short
		    FROM jobs j
		)
		SELECT count(*),
		       count(*) FILTER (WHERE status = 'succeeded'),
		       count(*) FILTER (WHERE runs = 0),
		       count(*) FILTER (WHERE runs = 1),
		       count(*) FILTER (WHERE runs > 1),
		       coalesce(max(runs), 0),
		       count(*) FILTER (WHERE runs > 1 + cut_short OR succeeded > 1),
		       (SELECT count(*) FROM job_attempts),
		       (SELECT count(*)
		        FROM job_attempts a LEFT JOIN bench_kills k ON k.worker_id = a.worker_id
		        WHERE a.status <> 'succeeded' AND NOT coalesce(`+cutShort+`, false)),
		       (SELECT count(*) FROM bench_executions e
		        WHERE NOT EXISTS (SELECT 1 FROM job_attempts a
		                          WHERE a.job_id = e.job_id AND a.attempt_number = e.attempt
		                            AND a.worker_id = e.worker_id))
		FROM per_job`).
		Scan(&c.Jobs, &c.Succeeded, &c.NeverRan, &c.RanOnce, &c.RanMoreThanOne, &c.MostRuns, &c.UnexplainedRuns,
			&c.Attempts, &c.Unexplained, &unrecorded)
	if err != nil {
		return c, chaos, nil, fmt.Errorf("check the chaos run: %w", err)
	}

	var requeue, rerun []float64
	var maxRequeue, maxRerun *float64
	err = pool.QueryRow(ctx, `
		SELECT count(*),
		       percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
		           ORDER BY extract(epoch FROM a.finished_at - k.killed_before)::float8),
		       max(extract(epoch FROM a.finished_at - k.killed_before))::float8,
		       percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
		           ORDER BY extract(epoch FROM n.started_at - k.killed_before)::float8),
		       max(extract(epoch FROM n.started_at - k.killed_before))::float8
		FROM job_attempts a
		JOIN bench_kills k ON k.worker_id = a.worker_id
		LEFT JOIN job_attempts n ON n.job_id = a.job_id AND n.attempt_number = a.attempt_number + 1
		WHERE `+cutShort).
		Scan(&chaos.Orphaned, &requeue, &maxRequeue, &rerun, &maxRerun)
	if err != nil {
		return c, chaos, nil, fmt.Errorf("measure recovery: %w", err)
	}
	if len(requeue) == 3 && maxRequeue != nil {
		chaos.Requeue = Dist{P50: requeue[0] * 1000, P95: requeue[1] * 1000, P99: requeue[2] * 1000, Max: *maxRequeue * 1000}
	}
	if len(rerun) == 3 && maxRerun != nil {
		chaos.Rerun = Dist{P50: rerun[0] * 1000, P95: rerun[1] * 1000, P99: rerun[2] * 1000, Max: *maxRerun * 1000}
	}

	var problems []string
	add := func(n int, format string) {
		if n != 0 {
			problems = append(problems, fmt.Sprintf(format, n))
		}
	}
	add(c.Jobs-c.Succeeded, "%d jobs were lost: they did not end as succeeded")
	add(c.NeverRan, "%d jobs never ran")
	add(c.Unexplained, "%d attempts did not succeed and no kill explains them")
	add(c.UnexplainedRuns, "%d jobs ran more often than kills explain")
	add(unrecorded, "%d handler runs match no attempt the queue recorded")
	return c, chaos, problems, nil
}

// databaseEnv names the variable that holds the benchmark database's URL.
const databaseEnv = "QUEUEFLOW_BENCH_DATABASE_URL"

// ChaosWorker is one worker process of a chaos run. It runs the real worker loop
// with a handler that records each run in bench_executions and then sleeps for
// the time its job asks for. It returns when ctx ends and the worker has drained.
func ChaosWorker(ctx context.Context, databaseURL, id string, concurrency int, lease, poll, reap time.Duration, stderr io.Writer) error {
	pool, err := store.OpenSized(ctx, databaseURL, int32(concurrency+extraConns))
	if err != nil {
		return err
	}
	defer pool.Close()
	// The handler's own connections, so its writes never wait behind heartbeats
	// and finalization, or the other way round.
	side, err := store.OpenSized(ctx, databaseURL, int32(concurrency))
	if err != nil {
		return err
	}
	defer side.Close()
	s, err := store.New(pool, jobs.DefaultBackoff())
	if err != nil {
		return err
	}
	logger, err := logging.New(stderr, "warn")
	if err != nil {
		return err
	}
	kinds := catalog.New(catalog.Kind{
		Name:     Kind,
		Validate: func(json.RawMessage) error { return nil },
		Handle: func(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
			var p payload
			if err := json.Unmarshal(job.Payload, &p); err != nil {
				return nil, jobs.Permanent(errors.New("not a payload this benchmark wrote"))
			}
			if _, err := side.Exec(ctx, `INSERT INTO bench_executions (job_id, attempt, worker_id) VALUES ($1, $2, $3)`,
				job.ID, job.Attempt, id); err != nil {
				return nil, fmt.Errorf("record the run: %w", err)
			}
			t := time.NewTimer(time.Duration(p.MS) * time.Millisecond)
			defer t.Stop()
			select {
			case <-t.C:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	})
	w, err := worker.New(s, kinds, worker.Config{
		WorkerID: id, Concurrency: concurrency, Lease: lease, PollInterval: poll, ReapInterval: reap,
		Notify: true, Logger: logger,
	})
	if err != nil {
		return err
	}
	return w.Run(ctx)
}
