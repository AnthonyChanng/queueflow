package bench

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// unreachable is a database URL nothing listens on. A command line that is
// refused, or that has nothing left to do, must never get as far as using it.
const unreachable = "postgres://nobody:secret-password@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"

type outcome struct {
	code           int
	stdout, stderr string
}

func runMain(t *testing.T, databaseURL string, args ...string) outcome {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), args, Env{
		Getenv: func(name string) string {
			if name == databaseEnv {
				return databaseURL
			}
			return ""
		},
		Stdout: &stdout, Stderr: &stderr, Executable: "bench",
	})
	return outcome{code, stdout.String(), stderr.String()}
}

func TestMainUsage(t *testing.T) {
	if got := runMain(t, ""); got.code != ExitUsage || got.stdout != "" || !strings.HasPrefix(got.stderr, "Usage: bench <command>") {
		t.Errorf("no command = %+v", got)
	}
	for _, arg := range []string{"help", "-h", "--help"} {
		if got := runMain(t, "", arg); got.code != ExitOK || got.stderr != "" || !strings.HasPrefix(got.stdout, "Usage: bench <command>") {
			t.Errorf("%s = %+v", arg, got)
		}
	}
	if got := runMain(t, "", "frobnicate"); got.code != ExitUsage || !strings.Contains(got.stderr, `unknown command "frobnicate"`) {
		t.Errorf("unknown command = %+v", got)
	}
	if got := runMain(t, "", "run", "-h"); got.code != ExitOK || !strings.Contains(got.stderr, "-prefill") {
		t.Errorf("run -h = exit %d, stderr %q", got.code, got.stderr)
	}
	// The worker command is for the chaos run, not for people.
	if got := runMain(t, "", "help"); strings.Contains(got.stdout, "chaos-worker") {
		t.Error("usage lists the chaos-worker command")
	}
}

func TestMainRefusesBadCommandLinesBeforeUsingTheDatabase(t *testing.T) {
	for _, tc := range []struct {
		name string
		url  string
		args []string
		want string
	}{
		{"run with no database named", "", []string{"run"}, "QUEUEFLOW_BENCH_DATABASE_URL is not set"},
		{"chaos with no database named", "  ", []string{"chaos"}, "QUEUEFLOW_BENCH_DATABASE_URL is not set"},
		{"a flag that does not exist", unreachable, []string{"run", "-frobnicate"}, "flag provided but not defined"},
		{"a stray argument", unreachable, []string{"run", "extra"}, `unexpected argument "extra"`},
		{"no jobs", unreachable, []string{"run", "-jobs", "0"}, "jobs must be"},
		{"a batch no claim could fill", unreachable, []string{"run", "-batch", "10", "-concurrency", "5"}, "concurrency must be at least the batch"},
		{"a paced prefill", unreachable, []string{"run", "-prefill", "-rate", "100"}, "cannot be combined with prefill"},
		{"no runs", unreachable, []string{"run", "-runs", "0"}, "runs must be at least 1"},
		{"continue with no file", unreachable, []string{"run", "-continue"}, "-continue needs -out"},
		{"chaos with one worker", unreachable, []string{"chaos", "-workers", "1"}, "workers must be 2"},
		{"chaos continue with no file", unreachable, []string{"chaos", "-continue"}, "-continue needs -out"},
		{"a worker with no ID", unreachable, []string{"chaos-worker"}, "-id is required"},
		{"report with no files", "", []string{"report"}, "give one or more results files"},
	} {
		got := runMain(t, tc.url, tc.args...)
		if got.code != ExitUsage || got.stdout != "" || !strings.Contains(got.stderr, tc.want) {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit %d mentioning %q", tc.name, got.code, got.stdout, got.stderr, ExitUsage, tc.want)
		}
		if strings.Contains(got.stderr, "secret-password") {
			t.Errorf("%s: the message shows the database password: %q", tc.name, got.stderr)
		}
	}
}

func TestMainFailsWhenTheDatabaseCannotBeReached(t *testing.T) {
	got := runMain(t, unreachable, "run", "-jobs", "10", "-workers", "1", "-batch", "1")
	if got.code != ExitFail || got.stdout != "" || got.stderr == "" {
		t.Errorf("run against nothing = %+v, want exit %d", got, ExitFail)
	}
	if strings.Contains(got.stderr, "secret-password") {
		t.Errorf("the message shows the database password: %q", got.stderr)
	}
	got = runMain(t, "mysql://example", "run", "-jobs", "10")
	if got.code != ExitFail || !strings.Contains(got.stderr, "must start with postgres://") {
		t.Errorf("run against a URL that is not PostgreSQL = %+v", got)
	}
}

func resultsFile(t *testing.T, results ...Result) string {
	t.Helper()
	var lines bytes.Buffer
	for _, r := range results {
		line, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		lines.Write(append(line, '\n'))
	}
	file := filepath.Join(t.TempDir(), "results.jsonl")
	if err := os.WriteFile(file, lines.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestReportCommand(t *testing.T) {
	first, second := resultsFile(t, drainRun(4, 2000), drainRun(4, 2400)), resultsFile(t, drainRun(4, 2200))
	got := runMain(t, "", "report", first, second)
	if got.code != ExitOK || got.stderr != "" || !strings.Contains(got.stdout, "| 3 | 2,200 (2,000 to 2,400) |") {
		t.Errorf("report of two files = exit %d, stderr %q:\n%s", got.code, got.stderr, got.stdout)
	}
	missing := filepath.Join(t.TempDir(), "absent.jsonl")
	if got := runMain(t, "", "report", missing); got.code != ExitFail || got.stdout != "" || !strings.Contains(got.stderr, "absent.jsonl") {
		t.Errorf("report of a missing file = %+v", got)
	}
	bad := filepath.Join(t.TempDir(), "bad.jsonl")
	if err := os.WriteFile(bad, []byte("{}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := runMain(t, "", "report", bad); got.code != ExitFail || !strings.Contains(got.stderr, "bad.jsonl: line 2") {
		t.Errorf("report of a damaged file = %+v", got)
	}
}

// A continued command whose results file already holds the wanted runs is done.
// It must not run anything, which the unreachable database would turn into an
// error.
func TestContinueDoesNothingWhenTheRunsAreAlreadyThere(t *testing.T) {
	have := Config{Jobs: 20000, Workers: 4, Batch: 10, Notify: true, Prefill: true}.withDefaults().describe()
	file := resultsFile(t, have, have, have)
	before, _ := os.ReadFile(file)
	args := []string{"run", "-prefill", "-jobs", "20000", "-workers", "4", "-batch", "10", "-runs", "3", "-continue", "-out", file}
	got := runMain(t, unreachable, args...)
	if got.code != ExitOK || got.stdout != "" || !strings.Contains(got.stderr, "already holds 3 usable runs") {
		t.Errorf("continue with nothing to do = %+v", got)
	}
	if after, _ := os.ReadFile(file); !bytes.Equal(before, after) {
		t.Error("continuing with nothing to do changed the results file")
	}
	// One more run is wanted, and a different setup has none: both must run, and
	// so fail here.
	for _, change := range [][]string{{"-runs", "4"}, {"-workers", "16"}} {
		if got := runMain(t, unreachable, append(args, change...)...); got.code != ExitFail {
			t.Errorf("continue with %v = exit %d, stderr %q; want it to try a run", change, got.code, got.stderr)
		}
	}
}

// repeat is what -runs does: it keeps going until it has the usable runs asked
// for, writes down every run, and stops at once when a run fails its check.
func TestRepeat(t *testing.T) {
	stepped := drainRun(4, 2000)
	stepped.ClockSteps = []string{"the host's clock moved by 3s"}
	failed := drainRun(4, 2000)
	failed.Problems = []string{"1 jobs never ran"}
	good := drainRun(4, 2000)

	for _, tc := range []struct {
		name      string
		wanted    int
		have      int
		results   []Result // what successive runs return; the last repeats
		wantCalls int
		wantErr   string
	}{
		{"every run usable", 3, 0, []Result{good}, 3, ""},
		{"some already in the file", 3, 2, []Result{good}, 1, ""},
		{"a run that saw a clock step is repeated", 2, 0, []Result{stepped, good}, 3, ""},
		{"gives up after twice the runs asked for", 2, 0, []Result{stepped}, 4, "only 0 of 2 runs were usable"},
		{"a failed check is not tried again", 3, 0, []Result{good, failed, good}, 2, "failed its correctness check"},
	} {
		file := filepath.Join(t.TempDir(), "out.jsonl")
		var stdout bytes.Buffer
		calls := 0
		err := repeat(tc.wanted, tc.have, file, Env{Stdout: &stdout, Stderr: &bytes.Buffer{}}, func(made int) (Result, error) {
			if made != calls {
				t.Errorf("%s: run %d was told %d runs had been made", tc.name, calls, made)
			}
			r := tc.results[min(calls, len(tc.results)-1)]
			calls++
			return r, nil
		})
		if calls != tc.wantCalls {
			t.Errorf("%s: %d runs were made, want %d", tc.name, calls, tc.wantCalls)
		}
		if (tc.wantErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
			t.Errorf("%s: error = %v, want %q", tc.name, err, tc.wantErr)
		}
		// Every run is on record, usable or not.
		data, _ := os.ReadFile(file)
		if lines := strings.Count(string(data), "\n"); lines != calls {
			t.Errorf("%s: the file holds %d results after %d runs", tc.name, lines, calls)
		}
		if printed := strings.Count(stdout.String(), "drain: 20,000 jobs"); printed != calls {
			t.Errorf("%s: %d results were printed after %d runs", tc.name, printed, calls)
		}
	}
	if err := repeat(0, 0, "", Env{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}}, nil); err == nil {
		t.Error("zero runs were accepted")
	}
}
