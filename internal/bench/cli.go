package bench

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"time"
)

// Exit codes of the bench command.
const (
	ExitOK    = 0
	ExitFail  = 1 // a run could not finish, or finished and failed its check
	ExitUsage = 2
)

const usage = `Usage: bench <command> [flags]

Commands:
  run     measure throughput, start latency, and claim latency
  chaos   kill worker processes under load and check that no job is lost
  report  print Markdown tables from results files

run and chaos read QUEUEFLOW_BENCH_DATABASE_URL. Each run works in a schema of
its own, which it drops when it ends. Run "bench <command> -h" for the flags.
`

// Env is what the command reads and writes besides its arguments.
type Env struct {
	Getenv     func(string) string
	Stdout     io.Writer
	Stderr     io.Writer
	Executable string // this program, which a chaos run starts again as its workers
}

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

// Main runs one bench command line, without the program name, and returns the
// process exit code. Results go to env.Stdout and progress to env.Stderr.
func Main(ctx context.Context, args []string, env Env) int {
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, usage)
		return ExitUsage
	}
	commands := map[string]func(context.Context, []string, Env) error{
		"run": runCommand, "chaos": chaosCommand, "report": reportCommand, "chaos-worker": chaosWorkerCommand,
	}
	name := args[0]
	if name == "help" || name == "-h" || name == "-help" || name == "--help" {
		fmt.Fprint(env.Stdout, usage)
		return ExitOK
	}
	command, ok := commands[name]
	if !ok {
		fmt.Fprintf(env.Stderr, "bench: unknown command %q\n\n%s", name, usage)
		return ExitUsage
	}
	err := command(ctx, args[1:], env)
	var usageErr usageError
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return ExitOK
	case errors.As(err, &usageErr), errors.Is(err, ErrInvalidConfig):
		fmt.Fprintf(env.Stderr, "bench %s: %v\n", name, err)
		return ExitUsage
	default:
		fmt.Fprintf(env.Stderr, "bench %s: %v\n", name, err)
		return ExitFail
	}
}

func newFlags(name string, env Env) *flag.FlagSet {
	fs := flag.NewFlagSet("bench "+name, flag.ContinueOnError)
	fs.SetOutput(env.Stderr)
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usageError{err.Error()}
	}
	if fs.NArg() > 0 {
		return usageError{fmt.Sprintf("unexpected argument %q", fs.Arg(0))}
	}
	return nil
}

func databaseURL(env Env) (string, error) {
	url := env.Getenv(databaseEnv)
	if strings.TrimSpace(url) == "" {
		// No fallback to DATABASE_URL: which PostgreSQL a number was measured on
		// should be a choice, not an accident.
		return "", usageError{databaseEnv + " is not set; point it at the PostgreSQL to measure"}
	}
	return url, nil
}

// usableIn counts the usable results in a results file that have the same
// setup as want. A file that does not exist holds none.
func usableIn(file string, want Result) (int, error) {
	f, err := os.Open(file)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	results, err := ReadResults(f)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", file, err)
	}
	n := 0
	for _, r := range results {
		if r.Valid() && sameSetup(r) == sameSetup(want) {
			n++
		}
	}
	return n, nil
}

// repeat runs one until out holds wanted usable results, counting the have it
// already held, and trying at most twice as often as there are results missing.
// Every result, usable or not, is printed and appended to out. one is given the
// number of runs this call has already made.
func repeat(wanted, have int, out string, env Env, one func(made int) (Result, error)) error {
	if wanted < 1 {
		return usageError{"runs must be at least 1"}
	}
	if have >= wanted {
		fmt.Fprintf(env.Stderr, "%s already holds %d usable runs of this setup; nothing to do\n", out, have)
		return nil
	}
	var sink io.Writer
	if out != "" {
		f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		sink = f
	}
	usable := have
	for try := 1; usable < wanted && try <= 2*(wanted-have); try++ {
		res, err := one(try - 1)
		if err != nil {
			return err
		}
		printResult(env.Stdout, res)
		if sink != nil {
			line, err := json.Marshal(res)
			if err != nil {
				return err
			}
			if _, err := sink.Write(append(line, '\n')); err != nil {
				return fmt.Errorf("write %s: %w", out, err)
			}
		}
		switch {
		case !res.OK():
			// Not something to try again: the run found a job that ran the wrong
			// number of times.
			return errors.New("the run failed its correctness check")
		case res.Valid():
			usable++
		}
	}
	switch {
	case usable < wanted:
		return fmt.Errorf("only %d of %d runs were usable: a clock was stepped during the others, which happens when the machine sleeps", usable, wanted)
	}
	return nil
}

func runCommand(ctx context.Context, args []string, env Env) error {
	fs := newFlags("run", env)
	var cfg Config
	fs.IntVar(&cfg.Jobs, "jobs", 20000, "jobs to run")
	fs.IntVar(&cfg.Workers, "workers", 4, "workers, each with its own claim loop and connection pool")
	fs.IntVar(&cfg.Batch, "batch", 10, "most jobs one claim takes")
	fs.IntVar(&cfg.Concurrency, "concurrency", 0, "handlers one worker runs at once (default: the batch)")
	fs.IntVar(&cfg.HandlerMS, "handler-ms", 0, "simulated work per job, in milliseconds")
	fs.BoolVar(&cfg.Notify, "notify", true, "enqueues notify and workers listen")
	fs.BoolVar(&cfg.Prefill, "prefill", false, "enqueue every job before workers start, to measure draining a backlog")
	fs.IntVar(&cfg.Enqueuers, "enqueuers", 8, "goroutines enqueuing jobs")
	fs.Float64Var(&cfg.Rate, "rate", 0, "jobs per second to enqueue while workers run (default: as fast as possible)")
	fs.DurationVar(&cfg.Poll, "poll", time.Second, "how long an idle worker waits before claiming again")
	fs.DurationVar(&cfg.Lease, "lease", 30*time.Second, "lease duration")
	fs.StringVar(&cfg.SyncCommit, "sync-commit", "", `set synchronous_commit to "on" or "off" for the benchmark's sessions`)
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Minute, "give up on one run after this long")
	fs.StringVar(&cfg.Label, "label", "", "text copied into each result, to tell experiments apart")
	runs := fs.Int("runs", 1, "usable runs wanted; a run during which a clock was stepped is repeated")
	out := fs.String("out", "", "append each result to this file as one line of JSON")
	carryOn := fs.Bool("continue", false, "count usable runs of this setup already in the -out file toward -runs")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if err := cfg.withDefaults().validate(); err != nil {
		return err
	}
	have, err := alreadyDone(*carryOn, *out, cfg.withDefaults().describe())
	if err != nil {
		return err
	}
	url, err := databaseURL(env)
	if err != nil {
		return err
	}
	cfg.DatabaseURL = url
	return repeat(*runs, have, *out, env, func(int) (Result, error) { return Run(ctx, cfg, env.Stderr) })
}

func alreadyDone(carryOn bool, out string, want Result) (int, error) {
	switch {
	case !carryOn:
		return 0, nil
	case out == "":
		return 0, usageError{"-continue needs -out, the file to continue"}
	}
	return usableIn(out, want)
}

func chaosCommand(ctx context.Context, args []string, env Env) error {
	fs := newFlags("chaos", env)
	var cfg ChaosConfig
	fs.IntVar(&cfg.Jobs, "jobs", 50000, "jobs to run")
	fs.IntVar(&cfg.Workers, "workers", 4, "worker processes")
	fs.IntVar(&cfg.Concurrency, "concurrency", 16, "handlers each worker process runs at once")
	fs.IntVar(&cfg.MinMS, "min-ms", 50, "shortest handler sleep, in milliseconds")
	fs.IntVar(&cfg.MaxMS, "max-ms", 200, "longest handler sleep, in milliseconds")
	fs.DurationVar(&cfg.KillMin, "kill-min", 5*time.Second, "shortest wait before the next kill")
	fs.DurationVar(&cfg.KillMax, "kill-max", 10*time.Second, "longest wait before the next kill")
	fs.DurationVar(&cfg.Lease, "lease", 2*time.Second, "lease duration; recovery after a kill takes about this long")
	fs.DurationVar(&cfg.Poll, "poll", 200*time.Millisecond, "how long an idle worker waits before claiming again")
	fs.DurationVar(&cfg.Reap, "reap", 500*time.Millisecond, "how often each worker recovers expired leases")
	fs.IntVar(&cfg.Enqueuers, "enqueuers", 16, "goroutines enqueuing jobs")
	fs.Uint64Var(&cfg.Seed, "seed", 0, "seed for job durations and the kill schedule (default: random, and recorded)")
	fs.DurationVar(&cfg.Timeout, "timeout", 30*time.Minute, "give up on one run after this long")
	fs.StringVar(&cfg.Label, "label", "", "text copied into each result")
	runs := fs.Int("runs", 1, "usable runs wanted")
	out := fs.String("out", "", "append each result to this file as one line of JSON")
	carryOn := fs.Bool("continue", false, "count usable runs of this setup already in the -out file toward -runs")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	cfg.WorkerCommand = []string{env.Executable, "chaos-worker"}
	if err := cfg.withDefaults().validate(); err != nil {
		return err
	}
	have, err := alreadyDone(*carryOn, *out, cfg.withDefaults().describe())
	if err != nil {
		return err
	}
	url, err := databaseURL(env)
	if err != nil {
		return err
	}
	cfg.DatabaseURL = url
	return repeat(*runs, have, *out, env, func(made int) (Result, error) {
		one := cfg
		if cfg.Seed != 0 {
			// Each run gets its own schedule, and a given seed still gives the same
			// schedules: seed, seed+1, and so on. A continued command carries on from
			// the runs its file already holds.
			one.Seed = cfg.Seed + uint64(have+made)
		}
		return RunChaos(ctx, one, env.Stderr)
	})
}

// chaosWorkerCommand is the worker process a chaos run starts. It is not listed
// in the usage text because nobody runs it by hand.
func chaosWorkerCommand(ctx context.Context, args []string, env Env) error {
	fs := newFlags("chaos-worker", env)
	id := fs.String("id", "", "worker ID")
	concurrency := fs.Int("concurrency", 1, "handlers at once")
	lease := fs.Duration("lease", 2*time.Second, "lease duration")
	poll := fs.Duration("poll", 200*time.Millisecond, "idle poll interval")
	reap := fs.Duration("reap", 500*time.Millisecond, "lease recovery interval")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *id == "" {
		return usageError{"-id is required"}
	}
	url, err := databaseURL(env)
	if err != nil {
		return err
	}
	return ChaosWorker(ctx, url, *id, *concurrency, *lease, *poll, *reap, env.Stderr)
}

func reportCommand(_ context.Context, args []string, env Env) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return usageError{"give one or more results files: bench report FILE..."}
	}
	var all []Result
	for _, name := range args {
		f, err := os.Open(name)
		if err != nil {
			return err
		}
		results, err := ReadResults(f)
		f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		all = append(all, results...)
	}
	WriteReport(env.Stdout, all)
	return nil
}

// printResult writes a short summary of one run for a person watching it.
func printResult(w io.Writer, r Result) {
	switch r.Mode {
	case "chaos":
		fmt.Fprintf(w, "chaos: %s jobs on %d worker processes (%d handlers each), lease %dms\n",
			whole(float64(r.Jobs)), r.Workers, r.Concurrency, r.LeaseMS)
	default:
		fmt.Fprintf(w, "%s: %s jobs, %d workers, batch %d, notify %s\n", r.Mode, whole(float64(r.Jobs)), r.Workers, r.Batch, onOff(r.Notify))
	}
	fmt.Fprintf(w, "  enqueue      %s jobs/s for %.1fs\n", whole(r.EnqueuePerSec), r.EnqueueSeconds)
	fmt.Fprintf(w, "  throughput   %s jobs/s over %.1fs\n", whole(r.PerSecond), r.Seconds)
	fmt.Fprintf(w, "  start        p50 %s ms, p95 %s ms, p99 %s ms (insert to first claim)\n",
		ms(r.StartLatency.P50), ms(r.StartLatency.P95), ms(r.StartLatency.P99))
	if r.Claims.WithJobs > 0 {
		fmt.Fprintf(w, "  claims       %s with jobs (%.1f jobs each), p50 %s ms, p99 %s ms; %s empty\n",
			whole(float64(r.Claims.WithJobs)), r.Claims.JobsPerClaim, ms(r.Claims.Latency.P50), ms(r.Claims.Latency.P99),
			whole(float64(r.Claims.Empty)))
	}
	if len(r.Waits) > 0 {
		var parts []string
		for _, s := range r.Waits[:min(4, len(r.Waits))] {
			parts = append(parts, fmt.Sprintf("%s %.0f%%", s.What, s.Share*100))
		}
		fmt.Fprintf(w, "  sessions     %s\n", strings.Join(parts, ", "))
	}
	if c := r.Chaos; c != nil {
		fmt.Fprintf(w, "  kills        %d, which cut short %d attempts (seed %d)\n", c.Kills, c.Orphaned, c.Seed)
		fmt.Fprintf(w, "  recovery     back in the queue p50 %.2fs, max %.2fs; running again p50 %.2fs, max %.2fs\n",
			c.Requeue.P50/1000, c.Requeue.Max/1000, c.Rerun.P50/1000, c.Rerun.Max/1000)
	}
	fmt.Fprintf(w, "  check        %s succeeded; ran once %s, more than once %s, never %s; %s attempts\n",
		whole(float64(r.Check.Succeeded)), whole(float64(r.Check.RanOnce)), whole(float64(r.Check.RanMoreThanOne)),
		whole(float64(r.Check.NeverRan)), whole(float64(r.Check.Attempts)))
	for _, p := range r.Problems {
		fmt.Fprintf(w, "  FAILED       %s\n", p)
	}
	for _, s := range r.ClockSteps {
		fmt.Fprintf(w, "  NOT USABLE   %s during the run\n", s)
	}
	fmt.Fprintln(w)
}
