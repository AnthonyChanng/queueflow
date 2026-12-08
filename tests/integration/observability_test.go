//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/api"
	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/logging"
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/worker"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// parseMetrics reads a metrics page with Prometheus's own parser, so these tests
// see what a Prometheus server would.
func parseMetrics(t *testing.T, text string) map[string]*dto.MetricFamily {
	t.Helper()
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatalf("Prometheus's parser rejected the page: %v\n%s", err, text)
	}
	return families
}

// series returns the one series of a family with exactly these label values.
func series(t *testing.T, families map[string]*dto.MetricFamily, name string, labelValues ...string) *dto.Metric {
	t.Helper()
	family, ok := families[name]
	if !ok {
		t.Fatalf("no metric named %s", name)
	}
	for _, m := range family.GetMetric() {
		var got []string
		for _, pair := range m.GetLabel() {
			got = append(got, pair.GetValue())
		}
		slices.Sort(got)
		want := slices.Sorted(slices.Values(labelValues))
		if slices.Equal(got, want) {
			return m
		}
	}
	t.Fatalf("%s has no series with labels %v", name, labelValues)
	return nil
}

func scrapeRegistry(t *testing.T, reg *metrics.Registry) string {
	t.Helper()
	var page bytes.Buffer
	if err := reg.WriteText(t.Context(), &page); err != nil {
		t.Fatal(err)
	}
	return page.String()
}

// seriesNames returns each sample line of a page without its value: the set of
// series, which a bounded metric keeps the same whatever happens.
func seriesNames(page string) []string {
	var names []string
	for line := range strings.Lines(page) {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		names = append(names, line[:strings.LastIndexByte(line, ' ')])
	}
	slices.Sort(names)
	return names
}

// logLines decodes JSON log output, failing the test on a line that is not JSON.
func logLines(t *testing.T, output string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(output) {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatalf("log line is not JSON: %q", line)
		}
		lines = append(lines, fields)
	}
	return lines
}

// One job that fails twice and then succeeds can be followed from the API's log
// line to the worker's, to its attempt history, and to the counters, by job ID
// and attempt number. That is the question an operator asks: what happened to
// this job?
func TestAJobCanBeFollowedThroughLogsAttemptsAndMetrics(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	logs := &syncBuffer{}
	logger, err := logging.New(logs, "info")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.New(s, catalog.Default(), api.PostgresReady(pool), logger))
	t.Cleanup(server.Close)
	h := apiHarness{url: server.URL, pool: pool, store: s}
	reg := metrics.NewRegistry()
	w := runWorker(t, s, catalog.Default(), worker.Config{WorkerID: "worker-a", Logger: logger, Metrics: reg})
	before := seriesNames(scrapeRegistry(t, reg))

	flaky, _ := h.submit(t, `{"kind":"demo.flaky","payload":{"fail_times":2}}`, "").body["job_id"].(string)
	plain, _ := h.submit(t, aggregateBody, "").body["job_id"].(string)
	// The API refuses a kind it does not know, so this stands for a job enqueued by
	// a newer release than the worker.
	unknown := submit(t, s, "mystery.kind", `{}`, 3)
	eventually(t, 10*time.Second, "the flaky job to succeed", statusIs(t, pool, flaky, "succeeded"))
	eventually(t, 10*time.Second, "the plain job to succeed", statusIs(t, pool, plain, "succeeded"))
	eventually(t, 10*time.Second, "the unknown job to die", statusIs(t, pool, unknown, "dead"))
	// A worker logs and counts an outcome after recording it. Stopping waits for that.
	if err := w.stop(t); err != nil {
		t.Fatal(err)
	}

	// Logs: one line when the API accepted the job, then one per attempt.
	var trail []map[string]any
	for _, line := range logLines(t, logs.String()) {
		if line["job_id"] == flaky {
			trail = append(trail, line)
		}
	}
	if len(trail) != 4 {
		t.Fatalf("%d log lines carry the job's ID, want 4:\n%s", len(trail), logs.String())
	}
	if trail[0]["msg"] != "job enqueued" || trail[0]["kind"] != "demo.flaky" || trail[0]["queue"] != "default" || trail[0]["existing"] != false {
		t.Errorf("first line = %v, want the API's job enqueued", trail[0])
	}
	history, err := s.ListAttempts(t.Context(), flaky)
	if err != nil || len(history) != 3 {
		t.Fatalf("attempt history = %+v, %v; want 3 attempts", history, err)
	}
	for i, line := range trail[1:] {
		attempt := history[i]
		wantMsg, wantStatus := "attempt failed", "failed"
		if i == 2 {
			wantMsg, wantStatus = "job succeeded", "succeeded"
		}
		if line["msg"] != wantMsg || line["level"] != "INFO" || line["attempt"] != float64(i+1) ||
			line["worker_id"] != "worker-a" || line["queue"] != "default" || line["kind"] != "demo.flaky" {
			t.Errorf("log line %d = %v, want %q for attempt %d by worker-a", i+1, line, wantMsg, i+1)
		}
		if _, ok := line["duration_ms"].(float64); !ok {
			t.Errorf("log line %d has no duration_ms: %v", i+1, line)
		}
		// The same attempt number and worker name find the stored attempt.
		if attempt.Number != i+1 || attempt.Status != wantStatus || attempt.WorkerID != "worker-a" {
			t.Errorf("stored attempt %d = %+v, want %s by worker-a", i+1, attempt, wantStatus)
		}
		if i < 2 {
			// A failure reads the same in the log and in the attempt's record.
			if attempt.ErrorSummary == nil || line["error"] != *attempt.ErrorSummary || line["status"] != "queued" || line["class"] != "retryable" {
				t.Errorf("attempt %d: log %v, stored summary %v", i+1, line, attempt.ErrorSummary)
			}
		}
	}

	// Metrics: the same three attempts, counted by outcome.
	page := scrapeRegistry(t, reg)
	families := parseMetrics(t, page)
	counter := func(kind, outcome string) float64 {
		return series(t, families, "queueflow_jobs_processed_total", "default", kind, outcome).GetCounter().GetValue()
	}
	if counter("demo.flaky", "retried") != 2 || counter("demo.flaky", "succeeded") != 1 {
		t.Errorf("demo.flaky: %v retried, %v succeeded; want 2 and 1", counter("demo.flaky", "retried"), counter("demo.flaky", "succeeded"))
	}
	if counter("numbers.aggregate", "succeeded") != 1 || counter("other", "dead") != 1 {
		t.Errorf("numbers.aggregate succeeded = %v, other dead = %v; want 1 and 1", counter("numbers.aggregate", "succeeded"), counter("other", "dead"))
	}
	var total float64
	for _, m := range families["queueflow_jobs_processed_total"].GetMetric() {
		total += m.GetCounter().GetValue()
	}
	if total != 5 {
		t.Errorf("attempts counted = %v, want 5 (3 + 1 + 1)", total)
	}
	if n := series(t, families, "queueflow_handler_duration_seconds", "default", "demo.flaky").GetHistogram().GetSampleCount(); n != 3 {
		t.Errorf("demo.flaky handler runs timed = %d, want 3", n)
	}
	if n := series(t, families, "queueflow_job_wait_seconds", "default").GetHistogram().GetSampleCount(); n != 5 {
		t.Errorf("claims with a wait time = %d, want 5", n)
	}
	// Every claimed job was in exactly one batch.
	if sum := series(t, families, "queueflow_claim_batch_size", "default").GetHistogram().GetSampleSum(); sum != 5 {
		t.Errorf("jobs across all claim batches = %v, want 5", sum)
	}

	// The set of series is the same as before any job ran, and nothing a job or a
	// worker brought with it became a label.
	if after := seriesNames(page); !slices.Equal(after, before) {
		t.Errorf("series changed while jobs ran:\nbefore %d: %v\nafter  %d: %v", len(before), before, len(after), after)
	}
	for _, private := range []string{flaky, plain, unknown, "worker-a", "mystery.kind", "planned failure"} {
		if strings.Contains(page, private) {
			t.Errorf("the metrics page contains %q", private)
		}
	}
	t.Logf("%d series before and after 5 attempts", len(before))
}

func TestWorkerCountsRecoveredLeases(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	// Two jobs whose worker vanished: one has an attempt left, one does not.
	retryable := enqueue(t, pool, jobSpec{maxAttempts: 2})
	exhausted := enqueue(t, pool, jobSpec{maxAttempts: 1})
	for _, job := range claim(t, s, jobs.DefaultQueue, 2) {
		expireLease(t, pool, job.JobID)
	}
	reg := metrics.NewRegistry()
	w := runWorker(t, s, catalog.Default(), worker.Config{Metrics: reg})
	eventually(t, 10*time.Second, "the job with an attempt left to succeed", statusIs(t, pool, retryable, "succeeded"))
	eventually(t, 10*time.Second, "the exhausted job to die", statusIs(t, pool, exhausted, "dead"))
	if err := w.stop(t); err != nil {
		t.Fatal(err)
	}

	families := parseMetrics(t, scrapeRegistry(t, reg))
	requeued := series(t, families, "queueflow_leases_recovered_total", "requeued").GetCounter().GetValue()
	dead := series(t, families, "queueflow_leases_recovered_total", "dead").GetCounter().GetValue()
	if requeued != 1 || dead != 1 {
		t.Errorf("recovered: %v requeued, %v dead; want 1 and 1", requeued, dead)
	}
	// Recovery finished the dead job, not a handler, so it is not a processed attempt.
	if n := series(t, families, "queueflow_jobs_processed_total", "default", "numbers.aggregate", "dead").GetCounter().GetValue(); n != 0 {
		t.Errorf("processed dead = %v, want 0", n)
	}
	if n := series(t, families, "queueflow_jobs_processed_total", "default", "numbers.aggregate", "succeeded").GetCounter().GetValue(); n != 1 {
		t.Errorf("processed succeeded = %v, want 1", n)
	}
}

func httpGet(t *testing.T, url string) (status int, contentType, body string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), string(raw)
}

func TestAPIMetricsReportQueueDepthFromPostgreSQL(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 4) // closed below, to make the collector fail
	s := newStore(t, pool, immediateRetry)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := metrics.NewRegistry()
	api.RegisterQueueDepth(reg, s)
	server := httptest.NewServer(api.New(s, catalog.Default(), api.PostgresReady(pool), logger,
		api.WithMetrics(reg.Handler(logger))))
	t.Cleanup(server.Close)

	status, contentType, page := httpGet(t, server.URL+"/metrics")
	if status != http.StatusOK || contentType != metrics.ContentType {
		t.Fatalf("GET /metrics = %d %q", status, contentType)
	}
	// No jobs means no queues, so the gauge is declared and has no series yet.
	// (Prometheus's parser accepts the page and leaves out a family with no samples.)
	if got := parseMetrics(t, page); len(got) != 0 || len(seriesNames(page)) != 0 ||
		!strings.Contains(page, "# TYPE queueflow_queue_jobs gauge\n") {
		t.Fatalf("an empty database: %d families parsed, want the gauge declared with no series:\n%s", len(got), page)
	}

	enqueue(t, pool, jobSpec{priority: 9})
	running := claimOne(t, s, jobs.DefaultQueue)
	enqueue(t, pool, jobSpec{})
	enqueue(t, pool, jobSpec{runAfter: "1 hour"}) // scheduled jobs are queued too
	enqueue(t, pool, jobSpec{queue: "mail"})
	kill(t, s, "mail")

	depth := func() map[string]float64 {
		t.Helper()
		status, _, page := httpGet(t, server.URL+"/metrics")
		if status != http.StatusOK {
			t.Fatalf("GET /metrics = %d\n%s", status, page)
		}
		got := map[string]float64{}
		for _, m := range parseMetrics(t, page)["queueflow_queue_jobs"].GetMetric() {
			labels := map[string]string{}
			for _, pair := range m.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			got[labels["queue"]+"/"+labels["state"]] = m.GetGauge().GetValue()
		}
		return got
	}
	want := map[string]float64{
		"default/queued": 2, "default/running": 1, "default/succeeded": 0, "default/dead": 0, "default/cancelled": 0,
		"mail/queued": 0, "mail/running": 0, "mail/succeeded": 0, "mail/dead": 1, "mail/cancelled": 0,
	}
	if got := depth(); !mapsEqual(got, want) {
		t.Fatalf("queue depth = %v\nwant %v", got, want)
	}
	// The next scrape reads the database again: no cache to go stale.
	if err := s.Complete(t.Context(), running.Lease, nil); err != nil {
		t.Fatal(err)
	}
	want["default/running"], want["default/succeeded"] = 0, 1
	if got := depth(); !mapsEqual(got, want) {
		t.Fatalf("queue depth after a job finished = %v\nwant %v", got, want)
	}

	// When the database cannot be read, the scrape fails as a whole. A page with
	// the queue depth missing would read as "no jobs".
	pool.Close()
	status, _, page = httpGet(t, server.URL+"/metrics")
	if status != http.StatusInternalServerError || strings.Contains(page, "queueflow_queue_jobs") {
		t.Fatalf("GET /metrics without a database = %d\n%s", status, page)
	}

	// The route exists only when the API was given a metrics handler.
	plain := httptest.NewServer(api.New(s, catalog.Default(), api.PostgresReady(pool), logger))
	t.Cleanup(plain.Close)
	if status, _, _ := httpGet(t, plain.URL+"/metrics"); status != http.StatusNotFound {
		t.Fatalf("GET /metrics on an API without metrics = %d, want 404", status)
	}
}

func mapsEqual(a, b map[string]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// The real worker binary serves its metrics on the address it is given, and
// reports the port it bound, so port 0 can be used.
func TestWorkerProcessServesMetrics(t *testing.T) {
	pool := newDatabase(t, true)
	proc := startWorkerProcess(t, pool,
		"QUEUEFLOW_METRICS_ADDR=127.0.0.1:0", "QUEUEFLOW_WORKER_ID=proc-a", "QUEUEFLOW_POLL=50ms")
	var addr string
	eventually(t, 20*time.Second, "the worker to report its metrics address", func() bool {
		for line := range strings.Lines(proc.logs.String()) {
			var fields map[string]any
			if json.Unmarshal([]byte(line), &fields) == nil && fields["msg"] == "metrics listening" {
				addr, _ = fields["addr"].(string)
			}
		}
		return addr != ""
	})
	if _, port, err := net.SplitHostPort(addr); err != nil || port == "0" {
		t.Fatalf("reported address %q, want the bound host and port", addr)
	}

	id := enqueue(t, pool, jobSpec{})
	eventually(t, 10*time.Second, "the job to succeed", statusIs(t, pool, id, "succeeded"))
	eventually(t, 5*time.Second, "the success to be counted", func() bool {
		status, contentType, page := httpGet(t, "http://"+addr+"/metrics")
		if status != http.StatusOK || contentType != metrics.ContentType {
			t.Fatalf("GET /metrics = %d %q", status, contentType)
		}
		families := parseMetrics(t, page)
		return series(t, families, "queueflow_jobs_processed_total", "default", "numbers.aggregate", "succeeded").GetCounter().GetValue() == 1
	})
	// The default log level records the finished attempt, with the job's ID.
	eventually(t, 5*time.Second, "the worker to log the success", func() bool {
		for line := range strings.Lines(proc.logs.String()) {
			var fields map[string]any
			if json.Unmarshal([]byte(line), &fields) == nil && fields["msg"] == "job succeeded" &&
				fields["job_id"] == id && fields["worker_id"] == "proc-a" && fields["attempt"] == float64(1) {
				return true
			}
		}
		return false
	})
	// Nothing but the metrics page is served there.
	if status, _, _ := httpGet(t, "http://"+addr+"/"); status != http.StatusNotFound {
		t.Fatalf("GET / on the metrics address = %d, want 404", status)
	}
}

// A setting the worker cannot honour stops it at startup, before it claims a job.
func TestWorkerProcessRejectsBadObservabilitySettings(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	for name, setting := range map[string]string{
		"QUEUEFLOW_METRICS_ADDR": "QUEUEFLOW_METRICS_ADDR=" + busy.Addr().String(),
		"QUEUEFLOW_LOG_LEVEL":    "QUEUEFLOW_LOG_LEVEL=loud",
	} {
		t.Run(name, func(t *testing.T) {
			pool := newDatabase(t, true)
			id := enqueue(t, pool, jobSpec{})
			proc := startWorkerProcess(t, pool, setting, "QUEUEFLOW_POLL=50ms")
			if state := proc.wait(t); state.Success() {
				t.Fatalf("the worker ran with %s", setting)
			}
			if logs := proc.logs.String(); !strings.Contains(logs, name) {
				t.Fatalf("the worker exited without naming %s:\n%s", name, logs)
			}
			if got := loadJob(t, pool, id); got.status != "queued" || got.attempts != 0 {
				t.Fatalf("job = %+v; a worker that refused to start must not have claimed it", got)
			}
		})
	}
}

func TestGetJobShowsRetryLineage(t *testing.T) {
	h := newAPI(t, true)
	source := enqueue(t, h.pool, jobSpec{})
	if err := h.store.Cancel(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	retried, err := h.store.Retry(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	from := h.do(t, http.MethodGet, "/v1/jobs/"+source, "", nil)
	if from.status != http.StatusOK || from.body["status"] != "cancelled" || from.body["retried_as"] != retried.JobID {
		t.Fatalf("source = %d %v, want retried_as %s", from.status, from.body, retried.JobID)
	}
	if _, has := from.body["retry_of"]; has {
		t.Fatalf("the source job reports a retry_of: %v", from.body)
	}
	to := h.do(t, http.MethodGet, "/v1/jobs/"+retried.JobID, "", nil)
	if to.status != http.StatusOK || to.body["status"] != "queued" || to.body["retry_of"] != source {
		t.Fatalf("copy = %d %v, want retry_of %s", to.status, to.body, source)
	}
	if _, has := to.body["retried_as"]; has {
		t.Fatalf("the copy reports a retried_as: %v", to.body)
	}
	// A job that was never retried has neither field.
	plain := h.do(t, http.MethodGet, "/v1/jobs/"+enqueue(t, h.pool, jobSpec{}), "", nil)
	for _, field := range []string{"retry_of", "retried_as"} {
		if _, has := plain.body[field]; has {
			t.Fatalf("an ordinary job reports %s: %v", field, plain.body)
		}
	}
}
