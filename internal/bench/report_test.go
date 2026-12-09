package bench

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testEnv() Environment {
	return Environment{
		Revision: "0123abc", Go: "go1.27.4", OS: "linux", Arch: "amd64", CPUs: 8, Postgres: "18.7",
		Settings:     map[string]string{"synchronous_commit": "on", "fsync": "on"},
		PostgresCPUs: 4, PostgresMemoryBytes: 2 << 30,
	}
}

func drainRun(workers int, perSecond float64) Result {
	cpu, throttled := 6.0, 1.0
	return Result{
		Mode: "drain", StartedAt: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC), Jobs: 20000, Workers: workers, Batch: 10,
		Concurrency: 10, Notify: true, Enqueuers: 8, PollMS: 1000, LeaseMS: 30000, Env: testEnv(),
		EnqueuePerSec: 5000, Seconds: 20000 / perSecond, PerSecond: perSecond,
		Claims: Claims{WithJobs: 4000, Latency: Dist{P50: 3.456, P99: 21.04}, JobsPerClaim: 5},
		Waits:  []WaitShare{{What: "IO:WalSync", Samples: 30, Share: 0.6}, {What: stateCPU, Samples: 20, Share: 0.4}},
		Load:   Load{Seconds: 2, WALBytes: 30_000_000, WALBytesPerJob: 1500, ServerCPUSeconds: &cpu, ServerThrottledSeconds: &throttled, ClientCPUSeconds: 1},
		Check:  Check{Jobs: 20000, Succeeded: 20000, RanOnce: 20000, MostRuns: 1, Attempts: 20000},
	}
}

func row(t *testing.T, report, startsWith string) string {
	t.Helper()
	for line := range strings.Lines(report) {
		if strings.HasPrefix(line, startsWith) {
			return strings.TrimSpace(line)
		}
	}
	t.Fatalf("no line starts with %q in:\n%s", startsWith, report)
	return ""
}

func TestReportGivesMedianAndRangePerSetup(t *testing.T) {
	stepped := drainRun(4, 9999)
	stepped.ClockSteps = []string{"the database's clock moved by 2.255s"}
	failed := drainRun(4, 8888)
	failed.Problems = []string{"1 jobs never ran"}
	results := []Result{
		drainRun(16, 3000), // listed after the 4-worker rows although it came first
		drainRun(4, 2100), drainRun(4, 1900), drainRun(4, 2600),
		stepped, failed,
	}
	var out bytes.Buffer
	WriteReport(&out, results)
	report := out.String()

	// Three usable runs: the median and the range. The two unusable runs, whose
	// figures would have changed both, are left out.
	if got, want := row(t, report, "|  | 4 | 10 | on | 20,000 |"), "|  | 4 | 10 | on | 20,000 | 3 | 2,100 (1,900 to 2,600) | 3.46 | 21.0 | 5.0 | 5,000 (5,000 to 5,000) |"; got != want {
		t.Errorf("row for 4 workers:\n got %s\nwant %s", got, want)
	}
	if got, want := row(t, report, "|  | 16 | 10 | on | 20,000 |"), "|  | 16 | 10 | on | 20,000 | 1 | 3,000 | 3.46 | 21.0 | 5.0 | 5,000 |"; got != want {
		t.Errorf("row for 16 workers:\n got %s\nwant %s", got, want)
	}
	if strings.Index(report, "|  | 4 | 10 |") > strings.Index(report, "|  | 16 | 10 |") {
		t.Error("rows are not in order of workers")
	}
	// 6 CPU seconds over 2 seconds is 3 CPUs.
	if got, want := row(t, report, "|  | 4 | 10 | on | 3.00 |"), "|  | 4 | 10 | on | 3.00 | 0.50 | 0.50 | 1500 | IO:WalSync 60%, running on a CPU 40% |"; got != want {
		t.Errorf("cost row:\n got %s\nwant %s", got, want)
	}
	for _, want := range []string{
		"Measured in 6 runs, started between 2026-12-08 10:00 UTC and 2026-12-08 10:00 UTC.",
		"- QueueFlow revision: `0123abc`\n",
		"- Benchmark process: go1.27.4 on linux/amd64, 8 CPUs\n",
		"- PostgreSQL: 18.7, container limited to 4 CPUs and 2.0 GiB of memory\n",
		"- PostgreSQL settings: fsync=on, synchronous_commit=on\n",
		"Left out of the tables: 1 runs during which a clock was stepped, and 1 drain or flow runs that failed their correctness check.",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
}

func TestReportSaysWhenRunsWereMeasuredOnDifferentThings(t *testing.T) {
	dirty := drainRun(4, 2000)
	dirty.Env.Revision, dirty.Env.Modified = "9999fff", true
	dirty.Env.PostgresCPUs, dirty.Env.PostgresMemoryBytes = 0, 0
	var out bytes.Buffer
	WriteReport(&out, []Result{drainRun(4, 2000), drainRun(4, 2100), dirty})
	report := out.String()
	for _, want := range []string{
		"- QueueFlow revision: `0123abc` (2 runs); `9999fff` with uncommitted changes (1 runs)\n",
		"- PostgreSQL: 18.7, container limited to 4 CPUs and 2.0 GiB of memory (2 runs); 18.7, no container limits that it could read (1 runs)\n",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
}

func TestReportKeepsDifferentSetupsApart(t *testing.T) {
	plain, labelled, async, slow, noNotify := drainRun(4, 2000), drainRun(4, 2200), drainRun(4, 4000), drainRun(4, 900), drainRun(4, 2050)
	labelled.Label = "second disk"
	async.SyncCommit = "off"
	slow.HandlerMS = 20
	noNotify.Notify = false
	var out bytes.Buffer
	WriteReport(&out, []Result{plain, labelled, async, slow, noNotify})
	report := out.String()
	for _, want := range []string{
		"|  | 4 | 10 | on | 20,000 | 1 | 2,000 |",
		"|  | 4 | 10 | off | 20,000 | 1 | 2,050 |",
		"| second disk | 4 | 10 | on | 20,000 | 1 | 2,200 |",
		"| synchronous_commit=off | 4 | 10 | on | 20,000 | 1 | 4,000 |",
		"| 20 ms handler | 4 | 10 | on | 20,000 | 1 | 900 |",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks a row starting %q:\n%s", want, report)
		}
	}
}

func TestReportFlowAndChaosTables(t *testing.T) {
	flow := func(p50 float64) Result {
		r := drainRun(4, 500)
		r.Mode, r.Jobs, r.Rate = "flow", 5000, 500
		r.StartLatency = Dist{P50: p50, P95: 150.2, P99: 990}
		return r
	}
	chaos := func(seed uint64, kills, cutShort, reran int) Result {
		r := drainRun(4, 480)
		r.Mode, r.Jobs, r.Concurrency, r.Batch, r.LeaseMS, r.Seconds = "chaos", 50000, 16, 16, 2000, 104.2
		r.Check = Check{Jobs: 50000, Succeeded: 50000, RanOnce: 50000 - reran, RanMoreThanOne: reran, MostRuns: 2, Attempts: 50000 + cutShort}
		r.Chaos = &ChaosResult{
			Seed: seed, Kills: kills, Orphaned: cutShort, ReapMS: 500, MinMS: 50, MaxMS: 200, KillMinMS: 5000, KillMaxMS: 10000,
			Requeue: Dist{P50: 2210, Max: 2490}, Rerun: Dist{P50: 2260, P99: 2700, Max: 2750},
		}
		return r
	}
	lost := chaos(9, 12, 180, 170)
	lost.Check.Succeeded, lost.Check.Unexplained, lost.Check.UnexplainedRuns = 49998, 3, 1
	lost.Problems = []string{"2 jobs were lost: they did not end as succeeded"}
	stepped := chaos(10, 1, 1, 1)
	stepped.ClockSteps = []string{"the host's clock moved by 9m19s"}

	var out bytes.Buffer
	WriteReport(&out, []Result{flow(0.55), flow(0.75), flow(0.61), chaos(7, 13, 200, 190), chaos(8, 14, 210, 205), lost, stepped})
	report := out.String()
	for _, want := range []string{
		"|  | 4 | 10 | on | 500 | 5,000 | 3 | 0.61 (0.55 to 0.75) | 150 (150 to 150) | 990 (990 to 990) | 500 (500 to 500) | 5,000 (5,000 to 5,000) |",
		"|  | 4 | 10 | on | 500 | 3.00 | 0.50 | 0.50 | 1500 |",
		"Each run: 4 worker processes with 16 handlers each, a handler that sleeps 50 to 200 ms, one worker killed with SIGKILL every 5 to 10 s and started again, a 2 s lease, and lease recovery every 0.5 s in each worker.",
		"| 1 | 7 | 50,000 | 13 | 200 | 190 | 2 | 0 | 0 | 0 | 2.21 / 2.49 | 2.26 / 2.70 / 2.75 | 104.2 | 480 |",
		// A chaos run that failed is the result that matters most: it stays in the table.
		"| 3 FAILED | 9 | 50,000 | 12 | 180 | 170 | 2 | 2 | 3 | 1 |",
		"| **All** | | 150,000 | 39 | 590 | 565 | | 2 | 3 | 1 | | | | |",
		"Left out of the tables: 1 runs during which a clock was stepped, and 0 drain or flow runs that failed their correctness check.",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
	if strings.Count(report, "| 50,000 |") != 3 {
		t.Errorf("the chaos run with a clock step is in the table:\n%s", report)
	}
}

func TestReportOfNothing(t *testing.T) {
	var out bytes.Buffer
	WriteReport(&out, nil)
	if got := out.String(); got != "No results.\n" {
		t.Errorf("report = %q", got)
	}
}

func TestResultsSurviveAFile(t *testing.T) {
	want := []Result{drainRun(4, 2100), drainRun(16, 3000)}
	want[1].Problems = []string{"1 jobs never ran"}
	var file bytes.Buffer
	for _, r := range want {
		line, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		file.Write(line)
		file.WriteString("\n\n") // a blank line is not a result
	}
	got, err := ReadResults(&file)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].PerSecond != 2100 || got[0].Env.PostgresCPUs != 4 || *got[0].Load.ServerCPUSeconds != 6 ||
		got[1].Workers != 16 || got[1].OK() || got[0].Claims.Latency.P99 != 21.04 || got[0].Waits[0].What != "IO:WalSync" {
		t.Errorf("results read back = %+v", got)
	}

	_, err = ReadResults(strings.NewReader("{\"mode\":\"drain\"}\nnot json\n"))
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("error for a bad line = %v, want it to name line 2", err)
	}
}

// Continuing counts only runs that can be used and that measured the same thing.
func TestUsableInCountsRunsOfTheSameSetup(t *testing.T) {
	want := drainRun(4, 0)
	stepped, failed, other := drainRun(4, 2000), drainRun(4, 2000), drainRun(16, 2000)
	stepped.ClockSteps = []string{"the host's clock moved by 3s"}
	failed.Problems = []string{"1 jobs never ran"}
	file := filepath.Join(t.TempDir(), "results.jsonl")
	var lines bytes.Buffer
	for _, r := range []Result{drainRun(4, 2000), stepped, drainRun(4, 2400), failed, other} {
		line, _ := json.Marshal(r)
		lines.Write(append(line, '\n'))
	}
	if err := os.WriteFile(file, lines.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if n, err := usableIn(file, want); err != nil || n != 2 {
		t.Errorf("usable runs of the setup = %d, %v, want 2", n, err)
	}
	want.Notify = false
	if n, err := usableIn(file, want); err != nil || n != 0 {
		t.Errorf("usable runs of a setup not in the file = %d, %v, want 0", n, err)
	}
	if n, err := usableIn(filepath.Join(t.TempDir(), "absent.jsonl"), want); err != nil || n != 0 {
		t.Errorf("a file that does not exist holds %d, %v, want 0 and no error", n, err)
	}
	if err := os.WriteFile(file, []byte("not json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := usableIn(file, want); err == nil {
		t.Error("a file that is not a results file was accepted")
	}
}

func TestNumberFormats(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 999.4: "999", 1000: "1,000", 1234567.5: "1,234,568", -1500: "-1,500"} {
		if got := whole(v); got != want {
			t.Errorf("whole(%v) = %q, want %q", v, got, want)
		}
	}
	for v, want := range map[float64]string{0.554: "0.55", 9.999: "10.0", 21.04: "21.0", 99.96: "100", 549.3: "549", 1445: "1,445"} {
		if got := ms(v); got != want {
			t.Errorf("ms(%v) = %q, want %q", v, got, want)
		}
	}
	if got := seconds(500); got != "0.5" {
		t.Errorf("seconds(500) = %q", got)
	}
	if got := seconds(10000); got != "10" {
		t.Errorf("seconds(10000) = %q", got)
	}
}
