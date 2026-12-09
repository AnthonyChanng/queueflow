package bench

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func validConfig() Config {
	return Config{Jobs: 100, Workers: 4, Batch: 10}.withDefaults()
}

func TestConfigDefaults(t *testing.T) {
	c := validConfig()
	if err := c.validate(); err != nil {
		t.Fatalf("a default run is refused: %v", err)
	}
	if c.Concurrency != 10 || c.Enqueuers != 8 || c.Poll != time.Second || c.Lease != 30*time.Second || c.Timeout != 10*time.Minute {
		t.Errorf("defaults = %+v", c)
	}
	if got := c.describe(); got.Mode != "flow" || got.Jobs != 100 || got.Workers != 4 || got.Batch != 10 || got.Concurrency != 10 || got.PollMS != 1000 || got.LeaseMS != 30000 {
		t.Errorf("describe = %+v", got)
	}
	c.Prefill = true
	if got := c.describe().Mode; got != "drain" {
		t.Errorf("a prefilled run is a %q, want drain", got)
	}
}

func TestConfigRefusesRunsItCannotMeasure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"no jobs", func(c *Config) { c.Jobs = 0 }, "jobs must be"},
		{"no workers", func(c *Config) { c.Workers = 0 }, "workers must be"},
		{"too many workers", func(c *Config) { c.Workers = 257 }, "workers must be"},
		{"no batch", func(c *Config) { c.Batch = 0; c.Concurrency = 1 }, "batch must be"},
		{"a batch over the store's limit", func(c *Config) { c.Batch = 101; c.Concurrency = 101 }, "batch must be"},
		{"a batch no claim could fill", func(c *Config) { c.Concurrency = 9 }, "concurrency must be at least the batch"},
		{"negative work", func(c *Config) { c.HandlerMS = -1 }, "handler-ms"},
		{"no enqueuers", func(c *Config) { c.Enqueuers = -1 }, "enqueuers"},
		{"a negative rate", func(c *Config) { c.Rate = -1 }, "rate must not be negative"},
		{"a paced prefill", func(c *Config) { c.Rate = 100; c.Prefill = true }, "cannot be combined with prefill"},
		{"an unknown commit mode", func(c *Config) { c.SyncCommit = "local" }, "sync-commit must be on or off"},
		{"a lease below the worker's minimum", func(c *Config) { c.Lease = 100 * time.Millisecond }, "lease at least"},
		{"no poll interval", func(c *Config) { c.Poll = -time.Second }, "poll and timeout must be positive"},
	} {
		c := validConfig()
		tc.change(&c)
		err := c.validate()
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want ErrInvalidConfig mentioning %q", tc.name, err, tc.want)
		}
	}
}

func validChaos() ChaosConfig {
	return ChaosConfig{
		WorkerCommand: []string{"bench", "chaos-worker"}, Jobs: 100, Workers: 4, Concurrency: 16,
		MinMS: 50, MaxMS: 200, KillMin: 5 * time.Second, KillMax: 10 * time.Second,
		Lease: 2 * time.Second, Poll: 200 * time.Millisecond, Reap: 500 * time.Millisecond,
	}.withDefaults()
}

func TestChaosConfig(t *testing.T) {
	c := validChaos()
	if err := c.validate(); err != nil {
		t.Fatalf("the default chaos run is refused: %v", err)
	}
	if c.Seed == 0 {
		t.Error("no seed was picked, so the run could not be repeated")
	}
	got := c.describe()
	if got.Mode != "chaos" || got.Chaos == nil || got.Chaos.Seed != c.Seed || got.Chaos.KillMinMS != 5000 || got.Chaos.ReapMS != 500 || got.LeaseMS != 2000 {
		t.Errorf("describe = %+v, chaos %+v", got, got.Chaos)
	}
	for _, tc := range []struct {
		name   string
		change func(*ChaosConfig)
		want   string
	}{
		{"no worker command", func(c *ChaosConfig) { c.WorkerCommand = nil }, "no worker command"},
		{"no jobs", func(c *ChaosConfig) { c.Jobs = 0 }, "jobs must be"},
		{"one worker, so nothing recovers its jobs", func(c *ChaosConfig) { c.Workers = 1 }, "workers must be 2"},
		{"no handlers", func(c *ChaosConfig) { c.Concurrency = 0 }, "concurrency must be"},
		{"handler times the wrong way round", func(c *ChaosConfig) { c.MinMS, c.MaxMS = 200, 50 }, "handler times"},
		{"kill intervals the wrong way round", func(c *ChaosConfig) { c.KillMin, c.KillMax = 10*time.Second, 5*time.Second }, "kill intervals"},
		{"no kill interval", func(c *ChaosConfig) { c.KillMin = 0 }, "kill intervals"},
		{"a lease below the worker's minimum", func(c *ChaosConfig) { c.Lease = time.Millisecond }, "lease must be at least"},
		{"no recovery interval", func(c *ChaosConfig) { c.Reap = 0 }, "recovery intervals positive"},
	} {
		c := validChaos()
		tc.change(&c)
		err := c.validate()
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want ErrInvalidConfig mentioning %q", tc.name, err, tc.want)
		}
	}
}

// The check for a run without kills: every job ran once, in one attempt, and
// succeeded. Each case breaks exactly one of those.
func TestCheckWithoutKills(t *testing.T) {
	// queue is what the queue's own tables hold: job rows, succeeded jobs,
	// attempt rows, and attempts that did not succeed.
	type queue struct{ stored, succeeded, attempts, failed int }
	for _, tc := range []struct {
		name  string
		runs  []int
		queue queue
		want  []string // one fragment per expected problem
	}{
		{"every job ran once", []int{1, 1, 1}, queue{3, 3, 3, 0}, nil},
		{"a job never ran", []int{1, 0, 1}, queue{3, 3, 3, 0}, []string{"1 jobs never ran"}},
		{"a job ran twice and the queue recorded one attempt", []int{1, 2, 1}, queue{3, 3, 3, 0},
			[]string{"1 jobs ran more than once, and no worker was killed"}},
		{"a job ran twice and the queue recorded both", []int{1, 2, 1}, queue{3, 3, 4, 1},
			[]string{"1 jobs ran more than once", "recorded 4 attempts for 3 jobs", "1 attempts did not succeed"}},
		{"a job row is missing", []int{1, 1, 1}, queue{2, 2, 2, 0},
			[]string{"holds 2 rows, and 3 jobs were enqueued", "1 jobs did not end as succeeded", "recorded 2 attempts for 3 jobs"}},
		{"a job ended dead", []int{1, 1, 1}, queue{3, 2, 3, 1},
			[]string{"1 jobs did not end as succeeded", "1 attempts did not succeed"}},
		{"a job the benchmark did not enqueue", []int{1, 1, 1}, queue{4, 3, 3, 0}, []string{"holds 4 rows, and 3 jobs were enqueued"}},
	} {
		c := tally(tc.runs)
		c.Succeeded, c.Attempts, c.Unexplained = tc.queue.succeeded, tc.queue.attempts, tc.queue.failed
		got := c.problems(tc.queue.stored)
		if len(got) != len(tc.want) {
			t.Errorf("%s: problems = %q, want %d of them", tc.name, got, len(tc.want))
			continue
		}
		for i, want := range tc.want {
			if !strings.Contains(got[i], want) {
				t.Errorf("%s: problem %d = %q, want it to mention %q", tc.name, i, got[i], want)
			}
		}
	}
}

func TestTallyCountsJobsByRuns(t *testing.T) {
	got := tally([]int{0, 1, 1, 2, 5, 0})
	want := Check{Jobs: 6, NeverRan: 2, RanOnce: 2, RanMoreThanOne: 2, MostRuns: 5, UnexplainedRuns: 2}
	if got != want {
		t.Errorf("tally = %+v, want %+v", got, want)
	}
}

func TestResultIsUsableOnlyWithoutProblemsOrClockSteps(t *testing.T) {
	if r := (Result{}); !r.OK() || !r.Valid() {
		t.Error("a clean result is not usable")
	}
	if r := (Result{Problems: []string{"1 jobs never ran"}}); r.OK() || r.Valid() {
		t.Error("a result that failed its check counts as usable")
	}
	if r := (Result{ClockSteps: []string{"the host's clock moved by 9m19s"}}); !r.OK() || r.Valid() {
		t.Error("a run that saw a clock step must pass its check and still not be a measurement")
	}
}

// Claims made while workers start are not part of the measured run, but the
// first one still says the worker is ready.
func TestClaimLogLeavesOutClaimsBeforeTheRun(t *testing.T) {
	l := &claimLog{first: make(chan struct{})}
	l.observe(9*time.Millisecond, 0)
	select {
	case <-l.first:
	default:
		t.Fatal("the first claim did not mark the worker ready")
	}
	l.observe(8*time.Millisecond, 3)
	l.counting.Store(true)
	l.observe(2*time.Millisecond, 4)
	l.observe(4*time.Millisecond, 6)
	l.observe(1*time.Millisecond, 0)
	got := summarizeClaims([]*claimLog{l, {first: make(chan struct{})}})
	if got.WithJobs != 2 || got.JobsPerClaim != 5 || got.Empty != 1 || got.Latency.Max != 4 || got.EmptyLatency.Max != 1 {
		t.Errorf("claims = %+v", got)
	}
}

func TestBetweenStaysInItsBounds(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	lo, hi := 5*time.Second, 10*time.Second
	sawLow, sawHigh := false, false
	for range 10_000 {
		d := between(r, lo, hi)
		if d < lo || d > hi {
			t.Fatalf("between = %s, outside %s to %s", d, lo, hi)
		}
		sawLow = sawLow || d < 6*time.Second
		sawHigh = sawHigh || d > 9*time.Second
	}
	if !sawLow || !sawHigh {
		t.Error("10,000 draws never came near one end of the range")
	}
	if d := between(r, lo, lo); d != lo {
		t.Errorf("between equal bounds = %s", d)
	}
}

func TestTailKeepsTheLastBytes(t *testing.T) {
	var out tail
	out.Write([]byte(strings.Repeat("a", 8<<10)))
	out.Write([]byte("the last line\n"))
	got := out.String()
	if len(got) > 8<<10 || !strings.HasSuffix(got, "the last line") || !strings.HasPrefix(got, "a") {
		t.Errorf("tail holds %d bytes ending %q", len(got), got[max(0, len(got)-20):])
	}
}

// queueState is a stand-in for the database's count of unfinished jobs.
type queueState struct {
	queued, running atomic.Int64
	asked           atomic.Int64
}

func (q *queueState) unfinished(context.Context) (int, int, error) {
	q.asked.Add(1)
	return int(q.queued.Load()), int(q.running.Load()), nil
}

func TestWaitUntilDoneLeavesTheDatabaseAloneWhileHandlersFinish(t *testing.T) {
	var q queueState
	q.running.Store(3)
	var returned atomic.Int64
	done := make(chan error, 1)
	go func() {
		done <- waitUntilDone(t.Context(), q.unfinished, &returned, 3, make(chan error), time.Hour)
	}()
	for range 3 {
		time.Sleep(60 * time.Millisecond) // several ticks of the wait
		if n := q.asked.Load(); n != 0 {
			t.Fatalf("the database was asked %d times while handlers were still finishing", n)
		}
		returned.Add(1)
	}
	// Every handler has returned, but the queue is still recording the last one.
	time.Sleep(60 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("returned %v while a job was still running", err)
	default:
	}
	q.running.Store(0)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not return after the last job finished")
	}
	if q.asked.Load() == 0 {
		t.Error("returned without asking the database")
	}
}

// A queue that marked a job done without running it leaves the handler count
// short for good. The wait must end so that the check can say so.
func TestWaitUntilDoneEndsWhenTheQueueIsEmptyAndHandlersAreMissing(t *testing.T) {
	var q queueState
	var returned atomic.Int64
	returned.Store(9) // of 10
	started := time.Now()
	err := waitUntilDone(t.Context(), q.unfinished, &returned, 10, make(chan error), 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(started); waited < 100*time.Millisecond || waited > 3*time.Second {
		t.Errorf("returned after %s, want soon after the 100 ms the count may stand still", waited)
	}
}

func TestWaitUntilDoneGivesUpAtTheDeadline(t *testing.T) {
	var q queueState
	q.queued.Store(4)
	q.running.Store(2)
	var returned atomic.Int64
	returned.Store(4)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	err := waitUntilDone(ctx, q.unfinished, &returned, 10, make(chan error), 50*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "4 of 10 handler runs returned, 4 jobs queued and 2 running") {
		t.Errorf("error = %v", err)
	}
	// It kept asking while the count stood still, but not on every tick.
	if n := q.asked.Load(); n < 2 || n > 10 {
		t.Errorf("the database was asked %d times in 300 ms with a 50 ms stall", n)
	}
}

func TestWaitUntilDoneReportsAWorkerThatStopped(t *testing.T) {
	var q queueState
	var returned atomic.Int64
	workerErrs := make(chan error, 1)
	workerErrs <- errors.New("handlers ignored cancellation")
	err := waitUntilDone(t.Context(), q.unfinished, &returned, 10, workerErrs, time.Hour)
	if err == nil || !strings.Contains(err.Error(), "a worker stopped during the run: handlers ignored cancellation") {
		t.Errorf("error = %v", err)
	}
}
