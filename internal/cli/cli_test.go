package cli

import (
	"bytes"
	"flag"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/anthonychanng/queueflow/internal/jobs"
)

type result struct {
	code           int
	stdout, stderr string
}

// run executes a command line that must be refused before any connection is
// made: reading DATABASE_URL is the first step of connecting, so it fails the test.
func run(t *testing.T, stdin string, args ...string) result {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), args, Env{
		Getenv: func(name string) string {
			t.Errorf("%q read %s: a refused command line must not reach the database", args, name)
			return ""
		},
		Stdin:  strings.NewReader(stdin),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	return result{code, stdout.String(), stderr.String()}
}

func TestUsageErrorsExitTwoBeforeConnecting(t *testing.T) {
	const payload = `{"numbers":[1,2,3]}`
	tests := []struct {
		name string
		args []string
		want string // must appear on standard error
	}{
		{"no command", nil, "Usage: queueflow <command>"},
		{"unknown command", []string{"purge"}, `unknown command "purge"`},
		{"enqueue without a kind", []string{"enqueue", "-payload", payload}, "-kind is required"},
		{"enqueue without a payload", []string{"enqueue", "-kind", "numbers.aggregate"}, "-payload is required"},
		{"enqueue with an unknown flag", []string{"enqueue", "-colour", "red"}, "flag provided but not defined"},
		{"enqueue with an extra argument", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload, "now"},
			`unexpected argument "now"`},
		{"negative delay", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload, "-delay", "-5s"},
			"-delay must not be negative"},
		{"delay and run-at", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload,
			"-delay", "5s", "-run-at", "2026-12-09T10:00:00Z"}, "use -delay or -run-at, not both"},
		{"delay and key", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload,
			"-delay", "5s", "-key", "order-17"}, "-delay cannot be used with -key"},
		{"run-at that is not a time", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload,
			"-run-at", "tomorrow"}, `-run-at "tomorrow" is not a time`},
		{"unknown kind", []string{"enqueue", "-kind", "email.send", "-payload", payload},
			"supported kinds: demo.flaky, demo.sleep, numbers.aggregate"},
		{"payload that is not JSON", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", "{numbers"},
			"invalid payload"},
		{"payload of the wrong shape", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":"many"}`},
			"invalid payload"},
		{"zero max attempts", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload, "-max-attempts", "0"},
			"max_attempts"},
		{"priority out of range", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload, "-priority", "40000"},
			"invalid priority"},
		{"queue name too long", []string{"enqueue", "-kind", "numbers.aggregate", "-payload", payload,
			"-queue", strings.Repeat("q", jobs.MaxQueueBytes+1)}, "invalid queue name"},
		{"stats with an argument", []string{"stats", "default"}, `unexpected argument "default"`},
		{"inspect without an ID", []string{"inspect"}, "give exactly one job ID (got 0 arguments)"},
		{"inspect with two IDs", []string{"inspect", "a", "b"}, "give exactly one job ID (got 2 arguments)"},
		{"retry without an ID", []string{"retry"}, "give exactly one job ID"},
		{"cancel without an ID", []string{"cancel"}, "give exactly one job ID"},
		{"cancel with an unknown flag", []string{"cancel", "-force", "abc"}, "flag provided but not defined"},
		{"migrate with an argument", []string{"migrate", "down"}, `unexpected argument "down"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, "", tt.args...)
			if got.code != ExitUsage {
				t.Errorf("exit code = %d, want %d", got.code, ExitUsage)
			}
			if !strings.Contains(got.stderr, tt.want) {
				t.Errorf("standard error = %q, want it to contain %q", got.stderr, tt.want)
			}
			if got.stdout != "" {
				t.Errorf("standard output = %q, want nothing: a script reading it must not take an error for a result", got.stdout)
			}
		})
	}
}

func TestHelpExitsZero(t *testing.T) {
	for _, arg := range []string{"help", "-h", "--help"} {
		got := run(t, "", arg)
		if got.code != ExitOK || !strings.Contains(got.stdout, "Commands:") || got.stderr != "" {
			t.Errorf("queueflow %s = exit %d, stdout %q, stderr %q; want the usage on standard output", arg, got.code, got.stdout, got.stderr)
		}
	}
	// Every command is listed, so a new one cannot be added without its line of help.
	for name := range commands {
		if !strings.Contains(usage, "\n  "+name+" ") {
			t.Errorf("the usage text does not list %q", name)
		}
		got := run(t, "", name, "-h")
		if got.code != ExitOK || !strings.Contains(got.stderr, "Usage: queueflow "+name) {
			t.Errorf("queueflow %s -h = exit %d, stderr %q", name, got.code, got.stderr)
		}
	}
}

func TestPayloadFromStandardInputIsCheckedTheSameWay(t *testing.T) {
	got := run(t, "\n  {numbers\n", "enqueue", "-kind", "numbers.aggregate", "-payload", "-")
	if got.code != ExitUsage || !strings.Contains(got.stderr, "invalid payload") {
		t.Errorf("bad JSON on standard input = exit %d, %q", got.code, got.stderr)
	}
	got = run(t, "", "enqueue", "-kind", "numbers.aggregate", "-payload", "-")
	if got.code != ExitUsage || !strings.Contains(got.stderr, "payload") {
		t.Errorf("empty standard input = exit %d, %q", got.code, got.stderr)
	}
	// One byte past the limit is refused by size, without reading the rest.
	huge := `"` + strings.Repeat("a", jobs.MaxPayloadBytes+100) + `"`
	got = run(t, huge, "enqueue", "-kind", "numbers.aggregate", "-payload", "-")
	if got.code != ExitUsage || !strings.Contains(got.stderr, "exceeds") {
		t.Errorf("oversized standard input = exit %d, %q", got.code, got.stderr)
	}
}

func TestAMissingDatabaseURLIsAFailureNotAUsageError(t *testing.T) {
	for _, args := range [][]string{
		{"stats"}, {"migrate"}, {"inspect", "abc"}, {"retry", "abc"}, {"cancel", "abc"},
		{"enqueue", "-kind", "numbers.aggregate", "-payload", `{"numbers":[1]}`},
	} {
		var stdout, stderr bytes.Buffer
		code := Run(t.Context(), args, Env{
			Getenv: func(string) string { return "" },
			Stdin:  strings.NewReader(""), Stdout: &stdout, Stderr: &stderr,
		})
		if code != ExitFail || !strings.Contains(stderr.String(), "DATABASE_URL is required") || stdout.Len() != 0 {
			t.Errorf("%q without DATABASE_URL = exit %d, stdout %q, stderr %q", args, code, stdout.String(), stderr.String())
		}
	}
}

func TestParseAcceptsFlagsBeforeAndAfterArguments(t *testing.T) {
	for _, args := range [][]string{
		{"-json", "abc"}, {"abc", "-json"}, {"-n", "3", "abc", "-json"}, {"abc", "-json", "-n=3"},
	} {
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		asJSON := fs.Bool("json", false, "")
		n := fs.Int("n", 3, "")
		rest, err := parse(fs, args)
		if err != nil || !slices.Equal(rest, []string{"abc"}) || !*asJSON || *n != 3 {
			t.Errorf("parse(%q) = %q, %v with json=%v n=%d; want [abc], json set", args, rest, err, *asJSON, *n)
		}
	}
	// After "--" everything is an argument, so an ID that starts with a dash can be given.
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Bool("json", false, "")
	if rest, err := parse(fs, []string{"--", "-json"}); err != nil || !slices.Equal(rest, []string{"-json"}) {
		t.Errorf(`parse("--", "-json") = %q, %v; want the argument "-json"`, rest, err)
	}
}

func TestOneLineKeepsStoredTextOnOneRow(t *testing.T) {
	if got := oneLine("dial tcp:\n\tconnection   refused\r\n"); got != "dial tcp: connection refused" {
		t.Errorf("oneLine = %q", got)
	}
}
