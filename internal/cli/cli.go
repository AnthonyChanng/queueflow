// Package cli implements the queueflow command: an operator's tool that acts on
// the database a deployment's API and workers share. It goes through the same
// store as they do, so it obeys the same rules.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Exit codes.
const (
	ExitOK    = 0
	ExitFail  = 1 // the command ran and failed, such as an unknown job ID
	ExitUsage = 2 // the command line was wrong; nothing was attempted
)

const usage = `Usage: queueflow <command> [flags]

Commands:
  enqueue   add a job
  stats     count jobs by queue and state
  inspect   show one job and its attempts
  retry     run a dead or cancelled job again, as a new job
  cancel    cancel a queued job
  migrate   apply pending database migrations

Every command reads DATABASE_URL. Run "queueflow <command> -h" for its flags.
`

const timeLayout = "2006-01-02T15:04:05.000Z07:00"

// Env is what a command reads and writes besides its arguments, so tests can
// run commands without a process.
type Env struct {
	Getenv func(string) string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Now    func() time.Time // nil means time.Now
}

// usageError marks a mistake in the command line.
type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func usagef(format string, args ...any) error {
	return usageError{fmt.Sprintf(format, args...)}
}

var commands = map[string]func(context.Context, []string, Env) error{
	"enqueue": enqueue,
	"stats":   stats,
	"inspect": inspect,
	"retry":   retry,
	"cancel":  cancel,
	"migrate": migrate,
}

// Run executes one command line, without the program name, and returns the
// process exit code. Results go to env.Stdout and everything else to env.Stderr,
// so a script can capture the result alone.
func Run(ctx context.Context, args []string, env Env) int {
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, usage)
		return ExitUsage
	}
	name := args[0]
	if name == "help" || name == "-h" || name == "-help" || name == "--help" {
		fmt.Fprint(env.Stdout, usage)
		return ExitOK
	}
	command, ok := commands[name]
	if !ok {
		fmt.Fprintf(env.Stderr, "queueflow: unknown command %q\n\n%s", name, usage)
		return ExitUsage
	}
	err := command(ctx, args[1:], env)
	var usageErr usageError
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp): // -h already printed the flags
		return ExitOK
	case errors.As(err, &usageErr):
		fmt.Fprintf(env.Stderr, "queueflow %s: %v\nRun \"queueflow %s -h\" for usage.\n", name, err, name)
		return ExitUsage
	default:
		fmt.Fprintf(env.Stderr, "queueflow %s: %v\n", name, err)
		return ExitFail
	}
}

func newFlags(name, synopsis string, env Env) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(env.Stderr)
	fs.Usage = func() {
		fmt.Fprintf(env.Stderr, "Usage: queueflow %s\n", synopsis)
		fs.PrintDefaults()
	}
	return fs
}

// parse reads flags and returns the other arguments. The flag package stops at
// the first argument that is not a flag; this keeps going, so "inspect ID -json"
// works like "inspect -json ID".
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, usageError{err.Error()}
		}
		if fs.NArg() == 0 {
			return positional, nil
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

// oneID parses a command whose only argument is a job ID.
func oneID(fs *flag.FlagSet, args []string) (string, error) {
	rest, err := parse(fs, args)
	if err != nil {
		return "", err
	}
	if len(rest) != 1 {
		return "", usagef("give exactly one job ID (got %d arguments)", len(rest))
	}
	return rest[0], nil
}

// open connects and refuses a database that lacks migrations, as the worker
// does: a command written for the current schema must not run on an older one.
// New jobs notify listening workers.
func open(ctx context.Context, env Env) (*pgxpool.Pool, *store.Store, error) {
	pool, err := store.Open(ctx, env.Getenv("DATABASE_URL"))
	if err != nil {
		return nil, nil, err
	}
	if err := migrations.CheckCurrent(ctx, pool); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("%w; run \"queueflow migrate\" first", err)
	}
	s, err := store.New(pool, jobs.DefaultBackoff(), store.WithNotify())
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	return pool, s, nil
}

func enqueue(ctx context.Context, args []string, env Env) error {
	fs := newFlags("enqueue", `enqueue -kind KIND -payload JSON [flags]`, env)
	kind := fs.String("kind", "", "job kind, such as numbers.aggregate (required)")
	payload := fs.String("payload", "", `payload as JSON, or "-" to read it from standard input (required)`)
	queue := fs.String("queue", "", `queue to add the job to (default "default")`)
	priority := fs.Int("priority", 0, "higher runs first within a queue")
	maxAttempts := fs.Int("max-attempts", 0, "attempts allowed, counting the first (default 3)")
	delay := fs.Duration("delay", 0, "run the job this long from now, such as 30s")
	runAt := fs.String("run-at", "", "run the job at this time, such as 2026-12-09T10:00:00Z")
	key := fs.String("key", "", "idempotency key: repeating the command with the same key returns the first job")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	switch {
	case len(rest) > 0:
		return usagef("unexpected argument %q", rest[0])
	case *kind == "":
		return usagef("-kind is required")
	case *payload == "":
		return usagef("-payload is required")
	case *delay < 0:
		return usagef("-delay must not be negative")
	case *delay > 0 && *runAt != "":
		return usagef("use -delay or -run-at, not both")
	case *delay > 0 && *key != "":
		// The run time is part of what a key is compared on. A delay gives a new time
		// on every run, so the repeat would be refused as a different request.
		return usagef("-delay cannot be used with -key: a repeat would compute a different time and conflict; use -run-at")
	}
	sub := jobs.Submission{Queue: *queue, Kind: *kind, Priority: *priority, IdempotencyKey: *key}
	// Only a flag that was given overrides the default, so "-max-attempts 0" is
	// refused like any other out-of-range value instead of meaning the default.
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "max-attempts" {
			sub.MaxAttempts = maxAttempts
		}
	})
	if *runAt != "" {
		t, err := time.Parse(time.RFC3339Nano, *runAt)
		if err != nil {
			return usagef("-run-at %q is not a time like 2026-12-09T10:00:00Z", *runAt)
		}
		sub.RunAt = t
	}
	if *delay > 0 {
		now := time.Now
		if env.Now != nil {
			now = env.Now
		}
		sub.RunAt = now().Add(*delay)
	}
	if *payload == "-" {
		// One byte over the limit is enough to tell that the payload is too large.
		data, err := io.ReadAll(io.LimitReader(env.Stdin, jobs.MaxPayloadBytes+1))
		if err != nil {
			return fmt.Errorf("read the payload from standard input: %w", err)
		}
		sub.Payload = json.RawMessage(strings.TrimSpace(string(data)))
	} else {
		sub.Payload = json.RawMessage(*payload)
	}
	// The API's checks, in the API's order, before touching the database: a kind no
	// worker can run must not get into the queue through this door either.
	if _, err := sub.Normalize(); err != nil {
		return usageError{err.Error()}
	}
	if err := catalog.Default().Validate(sub.Kind, sub.Payload); err != nil {
		if errors.Is(err, catalog.ErrUnknownKind) {
			return usagef("%v; supported kinds: %s", err, strings.Join(catalog.Default().Names(), ", "))
		}
		return usageError{err.Error()}
	}

	pool, s, err := open(ctx, env)
	if err != nil {
		return err
	}
	defer pool.Close()
	enqueued, err := s.Enqueue(ctx, sub)
	if err != nil {
		return err
	}
	if enqueued.Existing {
		fmt.Fprintln(env.Stderr, "a job with this key already exists; nothing was added")
	}
	fmt.Fprintln(env.Stdout, enqueued.JobID)
	return nil
}

type statsJSON struct {
	Queue            string   `json:"queue"`
	Queued           int64    `json:"queued"`
	Due              int64    `json:"due"`
	Running          int64    `json:"running"`
	Succeeded        int64    `json:"succeeded"`
	Dead             int64    `json:"dead"`
	Cancelled        int64    `json:"cancelled"`
	OldestDueSeconds *float64 `json:"oldest_due_seconds"`
}

func stats(ctx context.Context, args []string, env Env) error {
	fs := newFlags("stats", "stats [-json]", env)
	asJSON := fs.Bool("json", false, "print JSON instead of a table")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("unexpected argument %q", rest[0])
	}
	pool, s, err := open(ctx, env)
	if err != nil {
		return err
	}
	defer pool.Close()
	queues, err := s.Stats(ctx)
	if err != nil {
		return err
	}
	if *asJSON {
		out := make([]statsJSON, len(queues))
		for i, q := range queues {
			out[i] = statsJSON{Queue: q.Queue, Queued: q.Queued, Due: q.Due, Running: q.Running,
				Succeeded: q.Succeeded, Dead: q.Dead, Cancelled: q.Cancelled}
			if q.OldestDue != nil {
				seconds := q.OldestDue.Seconds()
				out[i].OldestDueSeconds = &seconds
			}
		}
		return writeJSON(env.Stdout, out)
	}
	if len(queues) == 0 {
		fmt.Fprintln(env.Stdout, "No jobs.")
		return nil
	}
	// DUE is the part of QUEUED that could run now. OLDEST DUE is how long the
	// longest-waiting of those has waited: the number that says workers are behind.
	w := tabwriter.NewWriter(env.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "QUEUE\tQUEUED\tDUE\tRUNNING\tSUCCEEDED\tDEAD\tCANCELLED\tOLDEST DUE")
	for _, q := range queues {
		oldest := "-"
		if q.OldestDue != nil {
			oldest = q.OldestDue.Round(time.Millisecond).String()
		}
		fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", q.Queue, q.Queued, q.Due, q.Running,
			q.Succeeded, q.Dead, q.Cancelled, oldest)
	}
	return w.Flush()
}

type jobJSON struct {
	JobID       string          `json:"job_id"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Status      jobs.Status     `json:"status"`
	Priority    int             `json:"priority"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	NextRunAt   time.Time       `json:"next_run_at"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	LastError   *string         `json:"last_error,omitempty"`
	RetryOf     *string         `json:"retry_of,omitempty"`
	RetriedAs   *string         `json:"retried_as,omitempty"`
}

type attemptJSON struct {
	Attempt      int        `json:"attempt"`
	Status       string     `json:"status"`
	WorkerID     string     `json:"worker_id"`
	ErrorClass   *string    `json:"error_class,omitempty"`
	ErrorCode    *string    `json:"error_code,omitempty"`
	ErrorSummary *string    `json:"error_summary,omitempty"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

func inspect(ctx context.Context, args []string, env Env) error {
	fs := newFlags("inspect", "inspect [-json] JOB_ID", env)
	asJSON := fs.Bool("json", false, "print JSON instead of text")
	id, err := oneID(fs, args)
	if err != nil {
		return err
	}
	pool, s, err := open(ctx, env)
	if err != nil {
		return err
	}
	defer pool.Close()
	job, err := s.GetJob(ctx, id)
	if err != nil {
		return notFound(err, id)
	}
	attempts, err := s.ListAttempts(ctx, id)
	if err != nil {
		return notFound(err, id)
	}

	if *asJSON {
		out := struct {
			Job      jobJSON       `json:"job"`
			Attempts []attemptJSON `json:"attempts"`
		}{
			Job: jobJSON{JobID: job.ID, Queue: job.Queue, Kind: job.Kind, Status: job.Status,
				Priority: job.Priority, Attempts: job.Attempts, MaxAttempts: job.MaxAttempts,
				NextRunAt: job.NextRunAt.UTC(), CreatedAt: job.CreatedAt.UTC(), UpdatedAt: job.UpdatedAt.UTC(),
				FinishedAt: utc(job.FinishedAt), Result: job.Result, LastError: job.LastError,
				RetryOf: job.RetryOf, RetriedAs: job.RetriedAs},
			Attempts: make([]attemptJSON, len(attempts)),
		}
		for i, a := range attempts {
			out.Attempts[i] = attemptJSON{Attempt: a.Number, Status: a.Status, WorkerID: a.WorkerID,
				ErrorClass: a.ErrorClass, ErrorCode: a.ErrorCode, ErrorSummary: a.ErrorSummary,
				StartedAt: a.StartedAt.UTC(), FinishedAt: utc(a.FinishedAt)}
		}
		return writeJSON(env.Stdout, out)
	}

	w := tabwriter.NewWriter(env.Stdout, 0, 0, 2, ' ', 0)
	row := func(label, value string) { fmt.Fprintf(w, "%s\t%s\n", label, value) }
	row("Job", job.ID)
	row("Queue", job.Queue)
	row("Kind", job.Kind)
	row("Status", string(job.Status))
	row("Priority", fmt.Sprint(job.Priority))
	row("Attempts", fmt.Sprintf("%d of %d", job.Attempts, job.MaxAttempts))
	row("Created", job.CreatedAt.UTC().Format(timeLayout))
	if job.Status == jobs.StatusQueued {
		row("Next run", job.NextRunAt.UTC().Format(timeLayout))
	}
	if job.FinishedAt != nil {
		row("Finished", job.FinishedAt.UTC().Format(timeLayout))
	}
	if job.LastError != nil {
		row("Last error", oneLine(*job.LastError))
	}
	if job.Result != nil {
		row("Result", oneLine(string(job.Result)))
	}
	if job.RetryOf != nil {
		row("Retry of", *job.RetryOf)
	}
	if job.RetriedAs != nil {
		row("Retried as", *job.RetriedAs)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if len(attempts) == 0 {
		fmt.Fprintln(env.Stdout, "\nNo attempts yet.")
		return nil
	}
	fmt.Fprintln(env.Stdout)
	w = tabwriter.NewWriter(env.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ATTEMPT\tSTATUS\tWORKER\tSTARTED\tTOOK\tERROR")
	for _, a := range attempts {
		took := "running"
		if a.FinishedAt != nil {
			took = a.FinishedAt.Sub(a.StartedAt).Round(time.Millisecond).String()
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s\n", a.Number, a.Status, a.WorkerID,
			a.StartedAt.UTC().Format(timeLayout), took, attemptError(a))
	}
	return w.Flush()
}

// attemptError joins an attempt's error fields as "class code: summary".
func attemptError(a store.AttemptView) string {
	var head []string
	for _, part := range []*string{a.ErrorClass, a.ErrorCode} {
		if part != nil {
			head = append(head, *part)
		}
	}
	out := strings.Join(head, " ")
	if a.ErrorSummary != nil {
		if out != "" {
			out += ": "
		}
		out += oneLine(*a.ErrorSummary)
	}
	if out == "" {
		return "-"
	}
	return out
}

// oneLine keeps stored text from breaking a table: it is a handler's error
// message or result, so it may hold newlines and tabs.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func retry(ctx context.Context, args []string, env Env) error {
	fs := newFlags("retry", "retry JOB_ID", env)
	id, err := oneID(fs, args)
	if err != nil {
		return err
	}
	pool, s, err := open(ctx, env)
	if err != nil {
		return err
	}
	defer pool.Close()
	retried, err := s.Retry(ctx, id)
	if err != nil {
		return notFound(err, id)
	}
	if retried.Existing {
		fmt.Fprintf(env.Stderr, "job %s was already retried; this is that retry. To run it once more, retry this job.\n", id)
	}
	fmt.Fprintln(env.Stdout, retried.JobID)
	return nil
}

func cancel(ctx context.Context, args []string, env Env) error {
	fs := newFlags("cancel", "cancel JOB_ID", env)
	id, err := oneID(fs, args)
	if err != nil {
		return err
	}
	pool, s, err := open(ctx, env)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := s.Cancel(ctx, id); err != nil {
		return notFound(err, id)
	}
	fmt.Fprintf(env.Stdout, "cancelled %s\n", id)
	return nil
}

func migrate(ctx context.Context, args []string, env Env) error {
	fs := newFlags("migrate", "migrate", env)
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("unexpected argument %q", rest[0])
	}
	pool, err := store.Open(ctx, env.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := migrations.Up(ctx, pool)
	if err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Applied %d migration(s); database is up to date.\n", applied)
	return nil
}

func notFound(err error, id string) error {
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("no job has ID %q", id)
	}
	return err
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
