//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	osexec "os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/cli"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

var uuidLine = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\n$`)

type cliResult struct {
	code           int
	stdout, stderr string
}

// id returns the job ID a command printed, failing the test if standard output
// is anything else: a script must be able to use it as it is.
func (r cliResult) id(t *testing.T) string {
	t.Helper()
	if r.code != cli.ExitOK || !uuidLine.MatchString(r.stdout) {
		t.Fatalf("exit %d, stdout %q, stderr %q; want one job ID on standard output", r.code, r.stdout, r.stderr)
	}
	return strings.TrimSpace(r.stdout)
}

type cliRunner struct {
	pool  *pgxpool.Pool
	now   func() time.Time
	stdin string
}

// run executes one command line in this process against the test's schema.
func (c cliRunner) run(t *testing.T, args ...string) cliResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := cli.Run(t.Context(), args, cli.Env{
		Getenv: func(name string) string {
			if name == "DATABASE_URL" {
				return c.pool.Config().ConnString()
			}
			return ""
		},
		Stdin: strings.NewReader(c.stdin), Stdout: &stdout, Stderr: &stderr, Now: c.now,
	})
	return cliResult{code, stdout.String(), stderr.String()}
}

func nextRunAt(t *testing.T, pool *pgxpool.Pool, id string) time.Time {
	t.Helper()
	var at time.Time
	if err := pool.QueryRow(t.Context(), "SELECT next_run_at FROM jobs WHERE id = $1", id).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func TestCLIMigrateBringsASchemaUpToDate(t *testing.T) {
	c := cliRunner{pool: newDatabase(t, false)}

	// Every other command refuses a schema that is behind, and says what to run.
	for _, args := range [][]string{
		{"stats"}, {"inspect", otherJobID}, {"retry", otherJobID}, {"cancel", otherJobID},
		{"enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[1]}`},
	} {
		got := c.run(t, args...)
		if got.code != cli.ExitFail || !strings.Contains(got.stderr, `run "queueflow migrate" first`) || got.stdout != "" {
			t.Errorf("%q before migrating = exit %d, stdout %q, stderr %q", args, got.code, got.stdout, got.stderr)
		}
	}

	got := c.run(t, "migrate")
	if want := fmt.Sprintf("Applied %d migration(s); database is up to date.\n", allMigrations); got.code != cli.ExitOK || got.stdout != want {
		t.Fatalf("migrate = exit %d, stdout %q, stderr %q; want %q", got.code, got.stdout, got.stderr, want)
	}
	if got := c.run(t, "migrate"); got.code != cli.ExitOK || got.stdout != "Applied 0 migration(s); database is up to date.\n" {
		t.Fatalf("second migrate = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
	if got := c.run(t, "stats"); got.code != cli.ExitOK || got.stdout != "No jobs.\n" {
		t.Fatalf("stats after migrating = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
}

func TestCLIEnqueueAddsTheJobItDescribes(t *testing.T) {
	pool := newDatabase(t, true)
	c := cliRunner{pool: pool}
	args := []string{"enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[1,2,3]}`,
		"-queue", "mail", "-priority", "5", "-max-attempts", "2", "-key", "order-17"}

	id := c.run(t, args...).id(t)
	got := loadCopy(t, pool, id)
	if got.queue != "mail" || got.kind != "numbers.aggregate" || got.payload != `{"numbers":[1,2,3]}` ||
		got.priority != 5 || got.max != 2 || got.status != "queued" || got.key == nil || *got.key != "order-17" {
		t.Fatalf("job = %+v", got)
	}

	// The same command again is the same job: safe to rerun after a lost connection.
	again := c.run(t, args...)
	if again.id(t) != id || !strings.Contains(again.stderr, "already exists") {
		t.Fatalf("repeat = stdout %q, stderr %q; want the first job's ID and a note", again.stdout, again.stderr)
	}
	// The key with different work is refused, and nothing is added.
	args[4] = `{"numbers":[9]}`
	conflict := c.run(t, args...)
	if conflict.code != cli.ExitFail || conflict.stdout != "" ||
		!strings.Contains(conflict.stderr, store.ErrIdempotencyConflict.Error()) {
		t.Fatalf("conflicting repeat = exit %d, stdout %q, stderr %q", conflict.code, conflict.stdout, conflict.stderr)
	}
	if n := countJobs(t, pool); n != 1 {
		t.Fatalf("%d jobs, want 1", n)
	}

	// Defaults, and a payload piped in.
	piped := cliRunner{pool: pool, stdin: "  {\"numbers\": [4, 5]}\n"}
	id = piped.run(t, "enqueue", "-kind", "numbers.aggregate", "-payload", "-").id(t)
	got = loadCopy(t, pool, id)
	if got.queue != "default" || got.payload != `{"numbers": [4, 5]}` || got.priority != 0 ||
		got.max != jobs.DefaultMaxAttempts || got.key != nil {
		t.Fatalf("piped job = %+v", got)
	}
	// Due now, by the database's clock: the test's own clock may differ from it.
	var dueNow bool
	if err := pool.QueryRow(t.Context(), `
		SELECT next_run_at BETWEEN clock_timestamp() - interval '1 minute' AND clock_timestamp()
		FROM jobs WHERE id = $1`, id).Scan(&dueNow); err != nil || !dueNow {
		t.Fatalf("a job with no schedule is due now = %v, %v; next_run_at is %s", dueNow, err, nextRunAt(t, pool, id))
	}

	// Scheduling: an exact time, and a delay from the command's own clock.
	runAt := time.Date(2031, 5, 6, 7, 8, 9, 123456000, time.UTC)
	id = c.run(t, "enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[1]}`,
		"-run-at", "2031-05-06T09:08:09.123456+02:00").id(t)
	if at := nextRunAt(t, pool, id); !at.Equal(runAt) {
		t.Fatalf("-run-at stored %s, want %s", at, runAt)
	}
	fixed := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	delayed := cliRunner{pool: pool, now: func() time.Time { return fixed }}
	id = delayed.run(t, "enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[1]}`, "-delay", "90s").id(t)
	if at := nextRunAt(t, pool, id); !at.Equal(fixed.Add(90 * time.Second)) {
		t.Fatalf("-delay 90s stored %s, want %s", at, fixed.Add(90*time.Second))
	}
}

// A job added from the command line starts as fast as one added through the API.
func TestCLIEnqueueWakesAListeningWorker(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	first := enqueue(t, pool, jobSpec{})
	// With a one-minute poll, only a notification can start the second job soon.
	runWorker(t, s, catalog.Default(), worker.Config{PollInterval: time.Minute, ReapInterval: time.Minute, Notify: true})
	eventually(t, 5*time.Second, "the first job", statusIs(t, pool, first, "succeeded"))

	id := cliRunner{pool: base}.run(t, "enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[2,3]}`).id(t)
	eventually(t, 5*time.Second, "the job from the command line", statusIs(t, pool, id, "succeeded"))
}

func TestCLIStatsShowsEachQueue(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	c := cliRunner{pool: pool}
	enqueue(t, pool, jobSpec{priority: 9})
	claimOne(t, s, jobs.DefaultQueue) // left running
	enqueue(t, pool, jobSpec{runAfter: "-5 seconds"})
	enqueue(t, pool, jobSpec{runAfter: "1 hour"})
	enqueue(t, pool, jobSpec{queue: "mail"})
	kill(t, s, "mail")

	got := c.run(t, "stats")
	if got.code != cli.ExitOK || got.stderr != "" {
		t.Fatalf("stats = exit %d, stderr %q", got.code, got.stderr)
	}
	lines := strings.Split(strings.TrimRight(got.stdout, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("stats printed %d lines, want a header and two queues:\n%s", len(lines), got.stdout)
	}
	if header := strings.Join(strings.Fields(lines[0]), " "); header != "QUEUE QUEUED DUE RUNNING SUCCEEDED DEAD CANCELLED OLDEST DUE" {
		t.Errorf("header = %q", header)
	}
	def, mail := strings.Fields(lines[1]), strings.Fields(lines[2])
	if len(def) != 8 || strings.Join(def[:7], " ") != "default 2 1 1 0 0 0" {
		t.Errorf("default row = %q, want 2 queued, 1 due, 1 running", lines[1])
	} else if oldest, err := time.ParseDuration(def[7]); err != nil || oldest < 5*time.Second || oldest > time.Minute {
		t.Errorf("default oldest due = %q, want a little over 5s", def[7])
	}
	if strings.Join(mail, " ") != "mail 0 0 0 0 1 0 -" {
		t.Errorf("mail row = %q, want 1 dead and no oldest due", lines[2])
	}
	// The columns line up, so the table reads as one.
	for _, line := range lines[1:] {
		if strings.Index(lines[0], "QUEUED") != strings.Index(line, strings.Fields(line)[1]) {
			t.Errorf("columns are not aligned:\n%s", got.stdout)
		}
	}

	var decoded []struct {
		Queue            string   `json:"queue"`
		Queued           int      `json:"queued"`
		Due              int      `json:"due"`
		Running          int      `json:"running"`
		Dead             int      `json:"dead"`
		OldestDueSeconds *float64 `json:"oldest_due_seconds"`
	}
	asJSON := c.run(t, "stats", "-json")
	if err := json.Unmarshal([]byte(asJSON.stdout), &decoded); err != nil || asJSON.code != cli.ExitOK {
		t.Fatalf("stats -json = exit %d, %v:\n%s", asJSON.code, err, asJSON.stdout)
	}
	if len(decoded) != 2 || decoded[0].Queue != "default" || decoded[0].Queued != 2 || decoded[0].Due != 1 ||
		decoded[0].Running != 1 || decoded[0].OldestDueSeconds == nil || *decoded[0].OldestDueSeconds < 5 {
		t.Errorf("stats -json default = %+v", decoded)
	}
	if len(decoded) == 2 && (decoded[1].Queue != "mail" || decoded[1].Dead != 1 || decoded[1].OldestDueSeconds != nil) {
		t.Errorf("stats -json mail = %+v, want 1 dead and a null oldest_due_seconds", decoded[1])
	}
}

func TestCLIInspectShowsAJobAndItsAttempts(t *testing.T) {
	pool := newDatabase(t, true)
	s := newStore(t, pool, immediateRetry)
	c := cliRunner{pool: pool}
	id := enqueue(t, pool, jobSpec{})

	fresh := c.run(t, "inspect", id)
	if fresh.code != cli.ExitOK || !strings.Contains(fresh.stdout, "No attempts yet.") ||
		!regexp.MustCompile(`(?m)^Next run\s+\d{4}-`).MatchString(fresh.stdout) {
		t.Fatalf("inspect of a new job = exit %d:\n%s%s", fresh.code, fresh.stdout, fresh.stderr)
	}

	// One failed attempt whose message has a line break, then a second one running.
	first := claimOne(t, s, jobs.DefaultQueue)
	if _, err := s.Fail(t.Context(), first.Lease, store.Failure{
		Class: jobs.ErrorRetryable, Code: "timeout", Summary: "dial tcp:\n\tconnection refused",
	}); err != nil {
		t.Fatal(err)
	}
	claimOne(t, s, jobs.DefaultQueue)

	got := c.run(t, "inspect", id)
	if got.code != cli.ExitOK || got.stderr != "" {
		t.Fatalf("inspect = exit %d, stderr %q", got.code, got.stderr)
	}
	for _, want := range []string{
		`(?m)^Job\s+` + id + `$`,
		`(?m)^Queue\s+default$`,
		`(?m)^Kind\s+numbers\.aggregate$`,
		`(?m)^Status\s+running$`,
		`(?m)^Attempts\s+2 of 3$`,
		`(?m)^Last error\s+dial tcp: connection refused$`,
		`(?m)^ATTEMPT\s+STATUS\s+WORKER\s+STARTED\s+TOOK\s+ERROR$`,
		`(?m)^1\s+failed\s+test-worker\s+\S+Z\s+\S+s\s+retryable timeout: dial tcp: connection refused$`,
		`(?m)^2\s+running\s+test-worker\s+\S+Z\s+running\s+-$`,
	} {
		if !regexp.MustCompile(want).MatchString(got.stdout) {
			t.Errorf("inspect output has no line matching %s:\n%s", want, got.stdout)
		}
	}
	if strings.Contains(got.stdout, "Next run") {
		t.Errorf("a running job shows a next run time:\n%s", got.stdout)
	}

	var decoded struct {
		Job struct {
			JobID    string `json:"job_id"`
			Status   string `json:"status"`
			Attempts int    `json:"attempts"`
		} `json:"job"`
		Attempts []struct {
			Attempt      int     `json:"attempt"`
			Status       string  `json:"status"`
			WorkerID     string  `json:"worker_id"`
			ErrorCode    *string `json:"error_code"`
			ErrorSummary *string `json:"error_summary"`
			FinishedAt   *string `json:"finished_at"`
		} `json:"attempts"`
	}
	// The flag works after the ID as well as before it.
	for _, args := range [][]string{{"inspect", "-json", id}, {"inspect", id, "-json"}} {
		asJSON := c.run(t, args...)
		if err := json.Unmarshal([]byte(asJSON.stdout), &decoded); err != nil || asJSON.code != cli.ExitOK {
			t.Fatalf("%q = exit %d, %v:\n%s", args, asJSON.code, err, asJSON.stdout)
		}
		a := decoded.Attempts
		if decoded.Job.JobID != id || decoded.Job.Status != "running" || decoded.Job.Attempts != 2 || len(a) != 2 ||
			a[0].Status != "failed" || a[0].ErrorCode == nil || *a[0].ErrorCode != "timeout" ||
			// JSON keeps the stored text as it is; only the table flattens it.
			a[0].ErrorSummary == nil || *a[0].ErrorSummary != "dial tcp:\n\tconnection refused" ||
			a[0].FinishedAt == nil || a[1].Status != "running" || a[1].FinishedAt != nil || a[1].WorkerID != testWorker {
			t.Errorf("%q decoded to %+v", args, decoded)
		}
	}

	for _, missing := range []string{otherJobID, "not-a-uuid"} {
		got := c.run(t, "inspect", missing)
		if got.code != cli.ExitFail || got.stdout != "" || !strings.Contains(got.stderr, fmt.Sprintf("no job has ID %q", missing)) {
			t.Errorf("inspect %s = exit %d, stdout %q, stderr %q", missing, got.code, got.stdout, got.stderr)
		}
	}
}

func TestCLICancelAndRetry(t *testing.T) {
	pool := newDatabase(t, true)
	c := cliRunner{pool: pool}
	id := enqueue(t, pool, jobSpec{queue: "mail", priority: 3})

	if got := c.run(t, "cancel", id); got.code != cli.ExitOK || got.stdout != "cancelled "+id+"\n" {
		t.Fatalf("cancel = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
	if got := loadJob(t, pool, id); got.status != "cancelled" {
		t.Fatalf("job after cancel = %+v", got)
	}
	// A second cancel changes nothing and says why, with a failing exit code.
	if got := c.run(t, "cancel", id); got.code != cli.ExitFail || got.stdout != "" || !strings.Contains(got.stderr, "is cancelled") {
		t.Fatalf("second cancel = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}

	retried := c.run(t, "retry", id)
	copyID := retried.id(t)
	if retried.stderr != "" || copyID == id {
		t.Fatalf("retry = stdout %q, stderr %q; want a new job's ID and no note", retried.stdout, retried.stderr)
	}
	if got := loadCopy(t, pool, copyID); got.status != "queued" || got.queue != "mail" || got.priority != 3 ||
		got.retryOf == nil || *got.retryOf != id {
		t.Fatalf("copy = %+v", got)
	}
	// Retrying again gives the same job, and says so.
	again := c.run(t, "retry", id)
	if again.id(t) != copyID || !strings.Contains(again.stderr, "already retried") {
		t.Fatalf("second retry = stdout %q, stderr %q; want %s and a note", again.stdout, again.stderr, copyID)
	}
	if n := countJobs(t, pool); n != 2 {
		t.Fatalf("%d jobs, want 2", n)
	}

	// Inspect shows the link from both ends.
	if got := c.run(t, "inspect", id); !regexp.MustCompile(`(?m)^Retried as\s+` + copyID + `$`).MatchString(got.stdout) {
		t.Errorf("inspect of the source does not name the copy:\n%s", got.stdout)
	}
	if got := c.run(t, "inspect", copyID); !regexp.MustCompile(`(?m)^Retry of\s+` + id + `$`).MatchString(got.stdout) {
		t.Errorf("inspect of the copy does not name the source:\n%s", got.stdout)
	}

	// The copy is queued, so it cannot be retried: it has not failed.
	if got := c.run(t, "retry", copyID); got.code != cli.ExitFail || got.stdout != "" || !strings.Contains(got.stderr, "is queued") {
		t.Fatalf("retry of a queued job = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
	for _, command := range []string{"retry", "cancel"} {
		got := c.run(t, command, otherJobID)
		if got.code != cli.ExitFail || got.stdout != "" || !strings.Contains(got.stderr, "no job has ID") {
			t.Errorf("%s of an unknown job = exit %d, stdout %q, stderr %q", command, got.code, got.stdout, got.stderr)
		}
	}
}

// The built program gives a shell what cli.Run returns: the result alone on
// standard output, and the exit code.
func TestQueueflowBinary(t *testing.T) {
	pool := newDatabase(t, true)
	bin := filepath.Join(t.TempDir(), "queueflow")
	build := osexec.Command("go", "build", "-o", bin, "github.com/anthonychanng/queueflow/cmd/queueflow")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/queueflow: %v\n%s", err, out)
	}
	run := func(args ...string) cliResult {
		t.Helper()
		cmd := osexec.CommandContext(t.Context(), bin, args...)
		// Later entries win, so this overrides any DATABASE_URL in the environment.
		cmd.Env = append(os.Environ(), "DATABASE_URL="+pool.Config().ConnString())
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		var exit *osexec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatalf("run queueflow %q: %v", args, err)
		}
		return cliResult{cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()}
	}

	id := run("enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[4,5]}`).id(t)
	if got := loadJob(t, pool, id); got.status != "queued" {
		t.Fatalf("job = %+v", got)
	}
	if got := run("stats"); got.code != cli.ExitOK || !regexp.MustCompile(`(?m)^default\s+1\s+1\s+0\s+0\s+0\s+0\s`).MatchString(got.stdout) {
		t.Fatalf("stats = exit %d:\n%s%s", got.code, got.stdout, got.stderr)
	}
	if got := run("inspect", otherJobID); got.code != cli.ExitFail || got.stdout != "" || !strings.Contains(got.stderr, "no job has ID") {
		t.Fatalf("inspect of an unknown job = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
	if got := run(); got.code != cli.ExitUsage || got.stdout != "" || !strings.Contains(got.stderr, "Usage: queueflow") {
		t.Fatalf("no command = exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}
	if got := run("enqueue", "-kind", "email.send", "-payload", `{}`); got.code != cli.ExitUsage || countJobs(t, pool) != 1 {
		t.Fatalf("enqueue of an unknown kind = exit %d with %d jobs; want exit 2 and still 1 job", got.code, countJobs(t, pool))
	}
}
