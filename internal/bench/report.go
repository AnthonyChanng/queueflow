package bench

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ReadResults reads results files: one JSON object per line.
func ReadResults(r io.Reader) ([]Result, error) {
	var out []Result
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		var res Result
		if err := json.Unmarshal([]byte(text), &res); err != nil {
			return nil, fmt.Errorf("line %d is not a result: %w", line, err)
		}
		out = append(out, res)
	}
	return out, scanner.Err()
}

// group is the runs of one configuration.
type group struct {
	first Result
	runs  []Result
}

// sameSetup is everything that makes two runs repeats of each other.
func sameSetup(r Result) string {
	return fmt.Sprintf("%s|%s|%d|%d|%d|%d|%d|%t|%d|%g|%d|%d|%s",
		r.Mode, r.Label, r.Jobs, r.Workers, r.Batch, r.Concurrency, r.HandlerMS, r.Notify,
		r.Enqueuers, r.Rate, r.PollMS, r.LeaseMS, r.SyncCommit)
}

func groupRuns(results []Result, mode string) []group {
	index := map[string]int{}
	var groups []group
	for _, r := range results {
		if r.Mode != mode || !r.Valid() {
			continue
		}
		key := sameSetup(r)
		i, ok := index[key]
		if !ok {
			i = len(groups)
			index[key] = i
			groups = append(groups, group{first: r})
		}
		groups[i].runs = append(groups[i].runs, r)
	}
	sort.SliceStable(groups, func(i, j int) bool {
		a, b := groups[i].first, groups[j].first
		switch {
		case a.Label != b.Label:
			return a.Label < b.Label
		case a.Workers != b.Workers:
			return a.Workers < b.Workers
		case a.Batch != b.Batch:
			return a.Batch < b.Batch
		case a.Notify != b.Notify:
			return !a.Notify
		default:
			return a.Rate < b.Rate
		}
	})
	return groups
}

func (g group) spread(pick func(Result) float64) Spread {
	values := make([]float64, len(g.runs))
	for i, r := range g.runs {
		values[i] = pick(r)
	}
	return spreadOf(values)
}

// whole formats a count or a rate with thousands separators.
func whole(v float64) string {
	s := strconv.FormatInt(int64(math.Round(v)), 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	if neg {
		return "-" + s
	}
	return s
}

// ms formats milliseconds to about three figures: two decimals below 10, one
// below 100, none above. The bounds are where rounding would add a digit.
func ms(v float64) string {
	switch {
	case v < 9.995:
		return strconv.FormatFloat(v, 'f', 2, 64)
	case v < 99.95:
		return strconv.FormatFloat(v, 'f', 1, 64)
	default:
		return whole(v)
	}
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// medianAndRange formats "median (min to max)".
func medianAndRange(s Spread, format func(float64) string) string {
	if s.N == 1 {
		return format(s.Median)
	}
	return fmt.Sprintf("%s (%s to %s)", format(s.Median), format(s.Min), format(s.Max))
}

// topWaits names the most common session states of a group, by mean share.
func (g group) topWaits(n int) string {
	share := map[string]float64{}
	for _, r := range g.runs {
		for _, w := range r.Waits {
			share[w.What] += w.Share / float64(len(g.runs))
		}
	}
	names := make([]string, 0, len(share))
	for name := range share {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		if share[names[i]] != share[names[j]] {
			return share[names[i]] > share[names[j]]
		}
		return names[i] < names[j]
	})
	var parts []string
	for _, name := range names[:min(n, len(names))] {
		parts = append(parts, fmt.Sprintf("%s %.0f%%", name, share[name]*100))
	}
	return strings.Join(parts, ", ")
}

// setup names what, besides the columns, sets a group apart.
func setup(r Result) string {
	parts := []string{}
	if r.Label != "" {
		parts = append(parts, r.Label)
	}
	if r.HandlerMS > 0 {
		parts = append(parts, fmt.Sprintf("%d ms handler", r.HandlerMS))
	}
	if r.SyncCommit != "" {
		parts = append(parts, "synchronous_commit="+r.SyncCommit)
	}
	return strings.Join(parts, ", ")
}

// distinct returns the different values pick gives over results, in first-seen
// order, each with the number of results that had it.
func distinct(results []Result, pick func(Result) string) []string {
	count := map[string]int{}
	var order []string
	for _, r := range results {
		v := pick(r)
		if count[v] == 0 {
			order = append(order, v)
		}
		count[v]++
	}
	if len(order) == 1 {
		return order
	}
	for i, v := range order {
		order[i] = fmt.Sprintf("%s (%d runs)", v, count[v])
	}
	return order
}

// writeEnvironment says what the results were measured on, from what each run
// recorded about itself.
func writeEnvironment(w io.Writer, results []Result) {
	line := func(name string, pick func(Result) string) {
		fmt.Fprintf(w, "- %s: %s\n", name, strings.Join(distinct(results, pick), "; "))
	}
	fmt.Fprintf(w, "Measured in %d runs, started between %s and %s.\n\n", len(results),
		firstStart(results).Format("2006-01-02 15:04 UTC"), lastStart(results).Format("2006-01-02 15:04 UTC"))
	line("QueueFlow revision", func(r Result) string {
		if r.Env.Modified {
			return "`" + r.Env.Revision + "` with uncommitted changes"
		}
		return "`" + r.Env.Revision + "`"
	})
	line("Benchmark process", func(r Result) string {
		return fmt.Sprintf("%s on %s/%s, %d CPUs", r.Env.Go, r.Env.OS, r.Env.Arch, r.Env.CPUs)
	})
	line("PostgreSQL", func(r Result) string {
		limits := "no container limits that it could read"
		if r.Env.PostgresCPUs > 0 || r.Env.PostgresMemoryBytes > 0 {
			cpus, memory := "no CPU limit", "no memory limit"
			if r.Env.PostgresCPUs > 0 {
				cpus = fmt.Sprintf("limited to %g CPUs", r.Env.PostgresCPUs)
			}
			if r.Env.PostgresMemoryBytes > 0 {
				memory = fmt.Sprintf("%.1f GiB of memory", float64(r.Env.PostgresMemoryBytes)/(1<<30))
			}
			limits = "container " + cpus + " and " + memory
		}
		return r.Env.Postgres + ", " + limits
	})
	line("PostgreSQL settings", func(r Result) string {
		names := make([]string, 0, len(r.Env.Settings))
		for name := range r.Env.Settings {
			names = append(names, name)
		}
		sort.Strings(names)
		for i, name := range names {
			names[i] = name + "=" + r.Env.Settings[name]
		}
		return strings.Join(names, ", ")
	})
	fmt.Fprintln(w)
}

func firstStart(results []Result) (t time.Time) {
	for i, r := range results {
		if i == 0 || r.StartedAt.Before(t) {
			t = r.StartedAt
		}
	}
	return t.UTC()
}

func lastStart(results []Result) (t time.Time) {
	for _, r := range results {
		if r.StartedAt.After(t) {
			t = r.StartedAt
		}
	}
	return t.UTC()
}

// cores formats CPU time as CPUs in use on average: CPU seconds per second.
func cores(cpuSeconds *float64, seconds float64) (float64, bool) {
	if cpuSeconds == nil || seconds <= 0 {
		return 0, false
	}
	return *cpuSeconds / seconds, true
}

// median returns the median of pick over the group's runs that have a value.
func (g group) median(pick func(Result) (float64, bool)) (float64, bool) {
	var values []float64
	for _, r := range g.runs {
		if v, ok := pick(r); ok {
			values = append(values, v)
		}
	}
	if len(values) == 0 {
		return 0, false
	}
	return spreadOf(values).Median, true
}

func orDash(v float64, ok bool, format string) string {
	if !ok {
		return "-"
	}
	return fmt.Sprintf(format, v)
}

// writeLoad prints, for each group, what the work cost and what PostgreSQL's
// sessions were doing.
func writeLoad(w io.Writer, groups []group, withRate bool) {
	fmt.Fprintln(w, "What the same runs cost, as medians. CPUs in use is CPU seconds per second of the run. Session states are samples of `pg_stat_activity` for the benchmark's sessions that were not idle.")
	fmt.Fprintln(w)
	rate, rule := "", ""
	if withRate {
		rate, rule = " Offered jobs/s |", " ---: |"
	}
	fmt.Fprintf(w, "| Setup | Workers | Batch | Notify |%s PostgreSQL CPUs in use | Throttled s per s | Benchmark CPUs in use | WAL bytes per job | Most common session states |\n", rate)
	fmt.Fprintf(w, "| --- | ---: | ---: | --- |%s ---: | ---: | ---: | ---: | --- |\n", rule)
	for _, g := range groups {
		r := g.first
		server, okServer := g.median(func(r Result) (float64, bool) { return cores(r.Load.ServerCPUSeconds, r.Load.Seconds) })
		throttled, okThrottled := g.median(func(r Result) (float64, bool) { return cores(r.Load.ServerThrottledSeconds, r.Load.Seconds) })
		client, okClient := g.median(func(r Result) (float64, bool) {
			return cores(&r.Load.ClientCPUSeconds, r.Load.Seconds)
		})
		wal, okWAL := g.median(func(r Result) (float64, bool) { return r.Load.WALBytesPerJob, r.Load.Seconds > 0 })
		offered := ""
		if withRate {
			offered = " unpaced |"
			if r.Rate > 0 {
				offered = " " + whole(r.Rate) + " |"
			}
		}
		fmt.Fprintf(w, "| %s | %d | %d | %s |%s %s | %s | %s | %s | %s |\n",
			setup(r), r.Workers, r.Batch, onOff(r.Notify), offered,
			orDash(server, okServer, "%.2f"), orDash(throttled, okThrottled, "%.2f"), orDash(client, okClient, "%.2f"),
			orDash(wal, okWAL, "%.0f"), g.topWaits(4))
	}
	fmt.Fprintln(w)
}

// WriteReport prints Markdown for results: what they were measured on, then one
// table row per configuration with the median and the range over its runs.
// Runs that failed their check or saw a clock step are left out of the tables
// and counted at the end.
func WriteReport(w io.Writer, results []Result) {
	if len(results) == 0 {
		fmt.Fprintln(w, "No results.")
		return
	}
	writeEnvironment(w, results)

	if groups := groupRuns(results, "drain"); len(groups) > 0 {
		fmt.Fprintln(w, "### Drain: workers emptying a backlog")
		fmt.Fprintln(w)
		fmt.Fprintln(w, "| Setup | Workers | Batch | Notify | Jobs | Runs | Jobs/s, median (range) | Claim p50 ms | Claim p99 ms | Jobs per claim | Enqueue jobs/s |")
		fmt.Fprintln(w, "| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |")
		for _, g := range groups {
			r := g.first
			fmt.Fprintf(w, "| %s | %d | %d | %s | %s | %d | %s | %s | %s | %.1f | %s |\n",
				setup(r), r.Workers, r.Batch, onOff(r.Notify), whole(float64(r.Jobs)), len(g.runs),
				medianAndRange(g.spread(func(r Result) float64 { return r.PerSecond }), whole),
				ms(g.spread(func(r Result) float64 { return r.Claims.Latency.P50 }).Median),
				ms(g.spread(func(r Result) float64 { return r.Claims.Latency.P99 }).Median),
				g.spread(func(r Result) float64 { return r.Claims.JobsPerClaim }).Median,
				medianAndRange(g.spread(func(r Result) float64 { return r.EnqueuePerSec }), whole))
		}
		fmt.Fprintln(w)
		writeLoad(w, groups, false)
	}

	if groups := groupRuns(results, "flow"); len(groups) > 0 {
		fmt.Fprintln(w, "### Flow: jobs arriving while workers run")
		fmt.Fprintln(w)
		fmt.Fprintln(w, "| Setup | Workers | Batch | Notify | Offered jobs/s | Jobs | Runs | Start p50 ms, median (range) | Start p95 ms | Start p99 ms | Jobs/s end to end | Enqueue jobs/s |")
		fmt.Fprintln(w, "| --- | ---: | ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | --- |")
		for _, g := range groups {
			r := g.first
			offered := "unpaced"
			if r.Rate > 0 {
				offered = whole(r.Rate)
			}
			fmt.Fprintf(w, "| %s | %d | %d | %s | %s | %s | %d | %s | %s | %s | %s | %s |\n",
				setup(r), r.Workers, r.Batch, onOff(r.Notify), offered, whole(float64(r.Jobs)), len(g.runs),
				medianAndRange(g.spread(func(r Result) float64 { return r.StartLatency.P50 }), ms),
				medianAndRange(g.spread(func(r Result) float64 { return r.StartLatency.P95 }), ms),
				medianAndRange(g.spread(func(r Result) float64 { return r.StartLatency.P99 }), ms),
				medianAndRange(g.spread(func(r Result) float64 { return r.PerSecond }), whole),
				medianAndRange(g.spread(func(r Result) float64 { return r.EnqueuePerSec }), whole))
		}
		fmt.Fprintln(w)
		writeLoad(w, groups, true)
	}

	var chaos []Result
	for _, r := range results {
		if r.Mode == "chaos" && r.Chaos != nil && len(r.ClockSteps) == 0 {
			chaos = append(chaos, r)
		}
	}
	if len(chaos) > 0 {
		first := chaos[0]
		fmt.Fprintln(w, "### Chaos: worker processes killed under load")
		fmt.Fprintln(w)
		fmt.Fprintf(w, "Each run: %d worker processes with %d handlers each, a handler that sleeps %d to %d ms, one worker killed with SIGKILL every %s to %s s and started again, a %s s lease, and lease recovery every %s s in each worker.\n\n",
			first.Workers, first.Concurrency, first.Chaos.MinMS, first.Chaos.MaxMS,
			seconds(first.Chaos.KillMinMS), seconds(first.Chaos.KillMaxMS), seconds(first.LeaseMS), seconds(first.Chaos.ReapMS))
		fmt.Fprintln(w, "| Run | Seed | Jobs | Kills | Attempts cut short by a kill | Jobs that ran more than once | Most runs of one job | Jobs lost | Attempts no kill explains | Runs no kill explains | Back in queue after kill, p50 / max s | Running again after kill, p50 / p99 / max s | Seconds | Jobs/s |")
		fmt.Fprintln(w, "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |")
		var kills, orphaned, reran, lost, unexplained, unexplainedRuns, jobs int
		for i, r := range chaos {
			c := r.Chaos
			run := strconv.Itoa(i + 1)
			if !r.OK() {
				run += " FAILED"
			}
			fmt.Fprintf(w, "| %s | %d | %s | %d | %d | %d | %d | %d | %d | %d | %.2f / %.2f | %.2f / %.2f / %.2f | %.1f | %s |\n",
				run, c.Seed, whole(float64(r.Jobs)), c.Kills, c.Orphaned, r.Check.RanMoreThanOne, r.Check.MostRuns,
				r.Check.Jobs-r.Check.Succeeded, r.Check.Unexplained, r.Check.UnexplainedRuns,
				c.Requeue.P50/1000, c.Requeue.Max/1000, c.Rerun.P50/1000, c.Rerun.P99/1000, c.Rerun.Max/1000,
				r.Seconds, whole(r.PerSecond))
			kills += c.Kills
			orphaned += c.Orphaned
			reran += r.Check.RanMoreThanOne
			lost += r.Check.Jobs - r.Check.Succeeded
			unexplained += r.Check.Unexplained
			unexplainedRuns += r.Check.UnexplainedRuns
			jobs += r.Jobs
		}
		fmt.Fprintf(w, "| **All** | | %s | %d | %d | %d | | %d | %d | %d | | | | |\n",
			whole(float64(jobs)), kills, orphaned, reran, lost, unexplained, unexplainedRuns)
		fmt.Fprintln(w)
	}

	failed, stepped := 0, 0
	for _, r := range results {
		switch {
		case len(r.ClockSteps) > 0:
			stepped++
		case !r.OK() && r.Mode != "chaos": // a failed chaos run is a row of its table
			failed++
		}
	}
	if failed+stepped > 0 {
		fmt.Fprintf(w, "Left out of the tables: %d runs during which a clock was stepped, and %d drain or flow runs that failed their correctness check.\n", stepped, failed)
	}
}

// seconds formats milliseconds as seconds without trailing zeros.
func seconds(ms int64) string {
	return strconv.FormatFloat(float64(ms)/1000, 'f', -1, 64)
}
