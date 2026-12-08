package metrics_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/anthonychanng/queueflow/internal/metrics"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func text(t *testing.T, reg *metrics.Registry) string {
	t.Helper()
	var b bytes.Buffer
	if err := reg.WriteText(t.Context(), &b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// parse reads text with the parser Prometheus itself uses, so these tests do not
// depend on this package's own reading of the format.
func parse(t *testing.T, text string) map[string]*dto.MetricFamily {
	t.Helper()
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatalf("Prometheus's parser rejected the output: %v\n%s", err, text)
	}
	return families
}

func labels(m *dto.Metric) map[string]string {
	out := map[string]string{}
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

func TestWriteTextMatchesTheFormat(t *testing.T) {
	reg := metrics.NewRegistry()
	processed := reg.Counter("queueflow_jobs_processed_total", "Attempts finished, by outcome.", "kind", "outcome")
	processed.With("b", "succeeded").Add(3)
	processed.With("a", "dead").Inc()
	wait := reg.Histogram("queueflow_job_wait_seconds", "Time a due job waited.", []float64{0.5, 1}, "queue")
	for _, v := range []float64{0.25, 0.5, 0.75, 8} { // 0.5 is in the 0.5 bucket: le is inclusive
		wait.With("default").Observe(v)
	}
	reg.GaugeFunc("queueflow_queue_jobs", "Jobs by state.", []string{"queue", "state"},
		func(context.Context) ([]metrics.Sample, error) {
			return []metrics.Sample{
				{Labels: []string{"default", "running"}, Value: 0},
				{Labels: []string{"default", "queued"}, Value: 2},
			}, nil
		})
	reg.Counter("queueflow_plain_total", "A counter with no labels.").With().Add(7)

	want := `# HELP queueflow_jobs_processed_total Attempts finished, by outcome.
# TYPE queueflow_jobs_processed_total counter
queueflow_jobs_processed_total{kind="a",outcome="dead"} 1
queueflow_jobs_processed_total{kind="b",outcome="succeeded"} 3
# HELP queueflow_job_wait_seconds Time a due job waited.
# TYPE queueflow_job_wait_seconds histogram
queueflow_job_wait_seconds_bucket{queue="default",le="0.5"} 2
queueflow_job_wait_seconds_bucket{queue="default",le="1"} 3
queueflow_job_wait_seconds_bucket{queue="default",le="+Inf"} 4
queueflow_job_wait_seconds_sum{queue="default"} 9.5
queueflow_job_wait_seconds_count{queue="default"} 4
# HELP queueflow_queue_jobs Jobs by state.
# TYPE queueflow_queue_jobs gauge
queueflow_queue_jobs{queue="default",state="queued"} 2
queueflow_queue_jobs{queue="default",state="running"} 0
# HELP queueflow_plain_total A counter with no labels.
# TYPE queueflow_plain_total counter
queueflow_plain_total 7
`
	got := text(t, reg)
	if got != want {
		t.Fatalf("output differs.\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestPrometheusParserReadsTheSameValues(t *testing.T) {
	reg := metrics.NewRegistry()
	processed := reg.Counter("queueflow_jobs_processed_total", "Attempts finished.", "kind", "outcome")
	processed.With("numbers.aggregate", "succeeded").Add(41)
	wait := reg.Histogram("queueflow_job_wait_seconds", "Wait.", metrics.DurationBuckets, "queue")
	for _, v := range []float64{0.0004, 0.001, 0.2, 400} {
		wait.With("default").Observe(v)
	}
	reg.GaugeFunc("queueflow_queue_jobs", "Depth.", []string{"queue", "state"},
		func(context.Context) ([]metrics.Sample, error) {
			return []metrics.Sample{{Labels: []string{"default", "queued"}, Value: 12}}, nil
		})

	families := parse(t, text(t, reg))
	if len(families) != 3 {
		t.Fatalf("parsed %d families, want 3", len(families))
	}

	counter := families["queueflow_jobs_processed_total"]
	if counter.GetType() != dto.MetricType_COUNTER || counter.GetHelp() != "Attempts finished." {
		t.Fatalf("counter family = %v %q", counter.GetType(), counter.GetHelp())
	}
	m := counter.GetMetric()[0]
	if got := labels(m); got["kind"] != "numbers.aggregate" || got["outcome"] != "succeeded" || m.GetCounter().GetValue() != 41 {
		t.Fatalf("counter = %v %v", got, m.GetCounter().GetValue())
	}

	hist := families["queueflow_job_wait_seconds"]
	if hist.GetType() != dto.MetricType_HISTOGRAM {
		t.Fatalf("histogram family type = %v", hist.GetType())
	}
	h := hist.GetMetric()[0].GetHistogram()
	if h.GetSampleCount() != 4 || h.GetSampleSum() != 0.0004+0.001+0.2+400 {
		t.Fatalf("histogram count = %d, sum = %v", h.GetSampleCount(), h.GetSampleSum())
	}
	// One bucket per bound, plus +Inf.
	if len(h.GetBucket()) != len(metrics.DurationBuckets)+1 {
		t.Fatalf("parsed %d buckets, want %d", len(h.GetBucket()), len(metrics.DurationBuckets)+1)
	}
	wantCumulative := map[float64]uint64{0.001: 2, 0.1: 2, 0.25: 3, 300: 3, math.Inf(1): 4}
	for _, b := range h.GetBucket() {
		if want, ok := wantCumulative[b.GetUpperBound()]; ok && b.GetCumulativeCount() != want {
			t.Errorf("bucket le=%v holds %d, want %d", b.GetUpperBound(), b.GetCumulativeCount(), want)
		}
	}

	gauge := families["queueflow_queue_jobs"]
	if gauge.GetType() != dto.MetricType_GAUGE || gauge.GetMetric()[0].GetGauge().GetValue() != 12 {
		t.Fatalf("gauge = %v %v", gauge.GetType(), gauge.GetMetric())
	}
}

func TestLabelValuesAndHelpAreEscaped(t *testing.T) {
	const value = "a\"b\\c\nd"
	const help = "Line one\nhas a back\\slash."
	reg := metrics.NewRegistry()
	reg.Counter("queueflow_odd_total", help, "name").With(value).Inc()
	reg.Counter("queueflow_bytes_total", "Invalid UTF-8.", "name").With("bad\xffbyte").Inc()

	out := text(t, reg)
	if !strings.Contains(out, `queueflow_odd_total{name="a\"b\\c\nd"} 1`) {
		t.Fatalf("label value is not escaped:\n%s", out)
	}
	if !strings.Contains(out, `# HELP queueflow_odd_total Line one\nhas a back\\slash.`) {
		t.Fatalf("help is not escaped:\n%s", out)
	}
	families := parse(t, out)
	odd := families["queueflow_odd_total"]
	if got := labels(odd.GetMetric()[0])["name"]; got != value || odd.GetHelp() != help {
		t.Fatalf("round trip gave label %q and help %q", got, odd.GetHelp())
	}
	if got := labels(families["queueflow_bytes_total"].GetMetric()[0])["name"]; got != "bad�byte" {
		t.Fatalf("invalid UTF-8 became %q, want the replacement character", got)
	}
}

func TestHistogramBucketsAreCumulativeAndInclusive(t *testing.T) {
	reg := metrics.NewRegistry()
	h := reg.Histogram("queueflow_batch", "Batch.", []float64{0, 1, 10}).With()
	for _, v := range []float64{0, 0, 1, 2, 10, 11} {
		h.Observe(v)
	}
	h.Observe(math.NaN()) // ignored
	if h.Count() != 6 {
		t.Fatalf("count = %d, want 6", h.Count())
	}
	out := text(t, reg)
	for _, line := range []string{
		`queueflow_batch_bucket{le="0"} 2`,
		`queueflow_batch_bucket{le="1"} 3`,
		`queueflow_batch_bucket{le="10"} 5`,
		`queueflow_batch_bucket{le="+Inf"} 6`,
		`queueflow_batch_sum 24`,
		`queueflow_batch_count 6`,
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("missing %q in:\n%s", line, out)
		}
	}
}

func TestConcurrentUseCountsEveryUpdate(t *testing.T) {
	const goroutines, each = 16, 2000
	reg := metrics.NewRegistry()
	counters := reg.Counter("queueflow_c_total", "C.", "who")
	histograms := reg.Histogram("queueflow_h", "H.", []float64{1, 2}, "who")
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			who := string(rune('a' + g%4)) // four series, created under contention
			for range each {
				counters.With(who).Inc()
				histograms.With(who).Observe(1)
			}
		})
	}
	wg.Go(func() { // scrape while the updates run
		for range 200 {
			if err := reg.WriteText(context.Background(), io.Discard); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()

	var count uint64
	var sum float64
	families := parse(t, text(t, reg))
	for _, m := range families["queueflow_c_total"].GetMetric() {
		count += uint64(m.GetCounter().GetValue())
	}
	for _, m := range families["queueflow_h"].GetMetric() {
		sum += m.GetHistogram().GetSampleSum()
	}
	if count != goroutines*each || sum != goroutines*each {
		t.Fatalf("counted %d and summed %v, want %d each", count, sum, goroutines*each)
	}
}

func TestRegisteringTheSameFamilyTwiceReturnsIt(t *testing.T) {
	reg := metrics.NewRegistry()
	first := reg.Counter("queueflow_jobs_total", "Jobs.", "queue")
	second := reg.Counter("queueflow_jobs_total", "Jobs.", "queue")
	first.With("a").Inc()
	if second.With("a").Value() != 1 {
		t.Fatal("the second registration is a different family")
	}
	if n := strings.Count(text(t, reg), "# TYPE"); n != 1 {
		t.Fatalf("%d families written, want 1", n)
	}
}

func TestProgrammingErrorsPanic(t *testing.T) {
	cases := map[string]func(*metrics.Registry){
		"empty metric name":       func(r *metrics.Registry) { r.Counter("", "x") },
		"metric name with a dash": func(r *metrics.Registry) { r.Counter("queue-flow", "x") },
		"metric name from a digit": func(r *metrics.Registry) {
			r.Counter("9lives", "x")
		},
		"label name with a colon": func(r *metrics.Registry) { r.Counter("ok_total", "x", "a:b") },
		"reserved label prefix":   func(r *metrics.Registry) { r.Counter("ok_total", "x", "__name") },
		"le on a histogram":       func(r *metrics.Registry) { r.Histogram("ok", "x", []float64{1}, "le") },
		"no buckets":              func(r *metrics.Registry) { r.Histogram("ok", "x", nil) },
		"unsorted buckets":        func(r *metrics.Registry) { r.Histogram("ok", "x", []float64{2, 1}) },
		"duplicate buckets":       func(r *metrics.Registry) { r.Histogram("ok", "x", []float64{1, 1}) },
		"same name, other labels": func(r *metrics.Registry) {
			r.Counter("ok_total", "x", "a")
			r.Counter("ok_total", "x", "b")
		},
		"same name, other type": func(r *metrics.Registry) {
			r.Counter("ok", "x")
			r.Histogram("ok", "x", []float64{1})
		},
		"too few label values":  func(r *metrics.Registry) { r.Counter("ok_total", "x", "a", "b").With("only-one") },
		"too many label values": func(r *metrics.Registry) { r.Histogram("ok", "x", []float64{1}).With("extra") },
	}
	for name, do := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			do(metrics.NewRegistry())
		})
	}
}

func TestHandlerServesTheTextFormat(t *testing.T) {
	reg := metrics.NewRegistry()
	reg.Counter("queueflow_jobs_total", "Jobs.").With().Add(5)
	rec := httptest.NewRecorder()
	reg.Handler(slog.New(slog.DiscardHandler)).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != metrics.ContentType {
		t.Fatalf("status %d, Content-Type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if got := parse(t, rec.Body.String())["queueflow_jobs_total"].GetMetric()[0].GetCounter().GetValue(); got != 5 {
		t.Fatalf("served value = %v, want 5", got)
	}
}

func TestHandlerFailsTheWholeScrapeWhenACollectorFails(t *testing.T) {
	reg := metrics.NewRegistry()
	reg.Counter("queueflow_jobs_total", "Jobs.").With().Add(5)
	reg.GaugeFunc("queueflow_queue_jobs", "Depth.", []string{"queue"},
		func(context.Context) ([]metrics.Sample, error) { return nil, errors.New("database is down") })
	var logs bytes.Buffer
	rec := httptest.NewRecorder()
	reg.Handler(slog.New(slog.NewTextHandler(&logs, nil))).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "queueflow_jobs_total") {
		t.Fatalf("a failed scrape still sent metrics:\n%s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), "database is down") || !strings.Contains(logs.String(), "queueflow_queue_jobs") {
		t.Fatalf("the failure was not logged with its cause: %s", logs.String())
	}
}

func TestGaugeFuncRejectsASampleWithTheWrongLabelCount(t *testing.T) {
	reg := metrics.NewRegistry()
	reg.GaugeFunc("queueflow_queue_jobs", "Depth.", []string{"queue", "state"},
		func(context.Context) ([]metrics.Sample, error) {
			return []metrics.Sample{{Labels: []string{"default"}, Value: 1}}, nil
		})
	if err := reg.WriteText(t.Context(), io.Discard); err == nil {
		t.Fatal("no error for a sample with one label value in a two-label family")
	}
}
