// Package metrics is a small registry of counters, histograms, and gauges that
// writes the Prometheus text exposition format, version 0.0.4.
//
// QueueFlow exposes a handful of metrics, so it implements the format here
// instead of depending on a client library. The tests check the output against
// Prometheus's own parser.
package metrics

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// ContentType is the media type of the text format WriteText produces.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// DurationBuckets are histogram upper bounds, in seconds, for durations from a
// millisecond to five minutes.
var DurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300}

// Registry holds metric families and writes them in registration order. It is
// safe for concurrent use.
type Registry struct {
	mu       sync.Mutex
	families []family
	byName   map[string]family
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{byName: map[string]family{}}
}

type family interface {
	desc() desc
	write(ctx context.Context, b *bytes.Buffer) error
}

// desc is what makes two registrations the same family.
type desc struct {
	name, help, kind string
	labels           []string
	buckets          []float64 // histograms only
}

func (d desc) equal(o desc) bool {
	return d.name == o.name && d.help == o.help && d.kind == o.kind &&
		slices.Equal(d.labels, o.labels) && slices.Equal(d.buckets, o.buckets)
}

// register returns the family named d.name, creating it with build if it does not
// exist. Registering the same definition twice returns the first family, so two
// workers in one process can share a registry. A different definition under the
// same name is a programming error and panics, as an invalid name does.
func (r *Registry) register(d desc, build func() family) family {
	if !validName(d.name, true) {
		panic(fmt.Sprintf("metrics: invalid metric name %q", d.name))
	}
	for _, l := range d.labels {
		if !validName(l, false) || strings.HasPrefix(l, "__") || (d.kind == "histogram" && l == "le") {
			panic(fmt.Sprintf("metrics: %s: invalid label name %q", d.name, l))
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if f, ok := r.byName[d.name]; ok {
		if !f.desc().equal(d) {
			panic(fmt.Sprintf("metrics: %s registered twice with different definitions", d.name))
		}
		return f
	}
	f := build()
	r.byName[d.name] = f
	r.families = append(r.families, f)
	return f
}

// Counter registers a counter family: a value that only goes up, such as jobs
// processed. Its name should end in _total.
func (r *Registry) Counter(name, help string, labels ...string) *CounterVec {
	d := desc{name: name, help: help, kind: "counter", labels: slices.Clone(labels)}
	return r.register(d, func() family {
		return &CounterVec{d: d, series: map[string]*Counter{}}
	}).(*CounterVec)
}

// Histogram registers a histogram family. buckets are the upper bounds, in
// increasing order; a final +Inf bucket is added.
func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	if len(buckets) == 0 || !sort.Float64sAreSorted(buckets) || math.IsNaN(buckets[0]) || math.IsInf(buckets[len(buckets)-1], 1) {
		panic(fmt.Sprintf("metrics: %s: buckets must be finite and increasing", name))
	}
	for i := 1; i < len(buckets); i++ {
		if buckets[i] == buckets[i-1] {
			panic(fmt.Sprintf("metrics: %s: duplicate bucket %v", name, buckets[i]))
		}
	}
	d := desc{name: name, help: help, kind: "histogram", labels: slices.Clone(labels), buckets: slices.Clone(buckets)}
	return r.register(d, func() family {
		return &HistogramVec{d: d, series: map[string]*Histogram{}}
	}).(*HistogramVec)
}

// Sample is one gauge value with its label values, in the order the family's
// label names were given.
type Sample struct {
	Labels []string
	Value  float64
}

// GaugeFunc registers a gauge family whose samples collect computes at each
// scrape. Use it for values read from elsewhere, such as queue depth read from
// PostgreSQL. If collect returns an error, the whole scrape fails.
func (r *Registry) GaugeFunc(name, help string, labels []string, collect func(context.Context) ([]Sample, error)) {
	d := desc{name: name, help: help, kind: "gauge", labels: slices.Clone(labels)}
	r.register(d, func() family { return &gaugeFunc{d: d, collect: collect} })
}

// CounterVec is a counter family: one Counter per combination of label values.
type CounterVec struct {
	d      desc
	mu     sync.RWMutex
	series map[string]*Counter
}

// Counter is one series of a counter family.
type Counter struct {
	values []string
	n      atomic.Uint64
}

// With returns the counter for these label values, creating it at zero. It
// panics if the number of values differs from the family's label names.
func (v *CounterVec) With(values ...string) *Counter {
	key := seriesKey(v.d, values)
	v.mu.RLock()
	c := v.series[key]
	v.mu.RUnlock()
	if c != nil {
		return c
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if c = v.series[key]; c == nil {
		c = &Counter{values: slices.Clone(values)}
		v.series[key] = c
	}
	return c
}

// Inc adds one.
func (c *Counter) Inc() { c.n.Add(1) }

// Add adds n.
func (c *Counter) Add(n uint64) { c.n.Add(n) }

// Value returns the current count.
func (c *Counter) Value() uint64 { return c.n.Load() }

func (v *CounterVec) desc() desc { return v.d }

func (v *CounterVec) write(_ context.Context, b *bytes.Buffer) error {
	v.mu.RLock()
	all := make([]*Counter, 0, len(v.series))
	for _, c := range v.series {
		all = append(all, c)
	}
	v.mu.RUnlock()
	slices.SortFunc(all, func(a, b *Counter) int { return slices.Compare(a.values, b.values) })
	writeHeader(b, v.d)
	for _, c := range all {
		writeSample(b, v.d.name, v.d.labels, c.values, "", "", strconv.FormatUint(c.n.Load(), 10))
	}
	return nil
}

// HistogramVec is a histogram family: one Histogram per combination of label
// values.
type HistogramVec struct {
	d      desc
	mu     sync.RWMutex
	series map[string]*Histogram
}

// Histogram is one series of a histogram family. It counts observations in
// fixed buckets and keeps their sum.
type Histogram struct {
	values []string
	upper  []float64
	counts []atomic.Uint64 // one per bucket, not cumulative; the last is +Inf
	sum    atomic.Uint64   // float64 bits
}

// With returns the histogram for these label values, creating it empty. It
// panics if the number of values differs from the family's label names.
func (v *HistogramVec) With(values ...string) *Histogram {
	key := seriesKey(v.d, values)
	v.mu.RLock()
	h := v.series[key]
	v.mu.RUnlock()
	if h != nil {
		return h
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if h = v.series[key]; h == nil {
		h = &Histogram{values: slices.Clone(values), upper: v.d.buckets, counts: make([]atomic.Uint64, len(v.d.buckets)+1)}
		v.series[key] = h
	}
	return h
}

// Observe records one value. A bucket's upper bound is inclusive, as Prometheus
// defines le. NaN is ignored: it would make the sum NaN for good.
func (h *Histogram) Observe(v float64) {
	if math.IsNaN(v) {
		return
	}
	// The first bucket whose bound is >= v; len(upper) is the +Inf bucket.
	h.counts[sort.SearchFloat64s(h.upper, v)].Add(1)
	for {
		old := h.sum.Load()
		if h.sum.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// Count returns how many values were observed.
func (h *Histogram) Count() uint64 {
	var n uint64
	for i := range h.counts {
		n += h.counts[i].Load()
	}
	return n
}

func (v *HistogramVec) desc() desc { return v.d }

func (v *HistogramVec) write(_ context.Context, b *bytes.Buffer) error {
	v.mu.RLock()
	all := make([]*Histogram, 0, len(v.series))
	for _, h := range v.series {
		all = append(all, h)
	}
	v.mu.RUnlock()
	slices.SortFunc(all, func(a, b *Histogram) int { return slices.Compare(a.values, b.values) })
	writeHeader(b, v.d)
	for _, h := range all {
		// The count is the total of the buckets as read here, so _count always
		// equals the +Inf bucket. The sum is read separately and may include an
		// observation that arrived a moment later.
		var cumulative uint64
		for i := range h.counts {
			cumulative += h.counts[i].Load()
			le := "+Inf"
			if i < len(h.upper) {
				le = formatFloat(h.upper[i])
			}
			writeSample(b, v.d.name+"_bucket", v.d.labels, h.values, "le", le, strconv.FormatUint(cumulative, 10))
		}
		writeSample(b, v.d.name+"_sum", v.d.labels, h.values, "", "", formatFloat(math.Float64frombits(h.sum.Load())))
		writeSample(b, v.d.name+"_count", v.d.labels, h.values, "", "", strconv.FormatUint(cumulative, 10))
	}
	return nil
}

type gaugeFunc struct {
	d       desc
	collect func(context.Context) ([]Sample, error)
}

func (g *gaugeFunc) desc() desc { return g.d }

func (g *gaugeFunc) write(ctx context.Context, b *bytes.Buffer) error {
	samples, err := g.collect(ctx)
	if err != nil {
		return err
	}
	for _, s := range samples {
		if len(s.Labels) != len(g.d.labels) {
			return fmt.Errorf("sample has %d label values, want %d", len(s.Labels), len(g.d.labels))
		}
	}
	samples = slices.Clone(samples)
	slices.SortFunc(samples, func(a, b Sample) int { return slices.Compare(a.Labels, b.Labels) })
	writeHeader(b, g.d)
	for _, s := range samples {
		writeSample(b, g.d.name, g.d.labels, s.Labels, "", "", formatFloat(s.Value))
	}
	return nil
}

// WriteText writes every family in the Prometheus text format. It writes nothing
// if a collector fails.
func (r *Registry) WriteText(ctx context.Context, w io.Writer) error {
	r.mu.Lock()
	families := slices.Clone(r.families)
	r.mu.Unlock()
	var b bytes.Buffer
	for _, f := range families {
		if err := f.write(ctx, &b); err != nil {
			return fmt.Errorf("collect %s: %w", f.desc().name, err)
		}
	}
	_, err := w.Write(b.Bytes())
	return err
}

// Handler serves the registry for a Prometheus scrape. If a collector fails, the
// response is 500 with no metrics: a scrape that silently lacked one family would
// read as "that value is zero".
func (r *Registry) Handler(log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var b bytes.Buffer
		if err := r.WriteText(req.Context(), &b); err != nil {
			log.Error("metrics collection failed", "error", err)
			http.Error(w, "metrics collection failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentType)
		_, _ = w.Write(b.Bytes()) // a write error means the scraper left
	})
}

func seriesKey(d desc, values []string) string {
	if len(values) != len(d.labels) {
		panic(fmt.Sprintf("metrics: %s takes %d label values (%s), got %d",
			d.name, len(d.labels), strings.Join(d.labels, ", "), len(values)))
	}
	// 0xFF never occurs in valid UTF-8, so distinct value lists give distinct keys.
	return strings.Join(values, "\xff")
}

func writeHeader(b *bytes.Buffer, d desc) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", d.name, helpEscaper.Replace(d.help), d.name, d.kind)
}

// writeSample writes one line: name{labels} value. extraName and extraValue add a
// last label, which histograms use for le.
func writeSample(b *bytes.Buffer, name string, labelNames, labelValues []string, extraName, extraValue, value string) {
	b.WriteString(name)
	if len(labelNames) > 0 || extraName != "" {
		b.WriteByte('{')
		for i, l := range labelNames {
			if i > 0 {
				b.WriteByte(',')
			}
			writeLabel(b, l, labelValues[i])
		}
		if extraName != "" {
			if len(labelNames) > 0 {
				b.WriteByte(',')
			}
			writeLabel(b, extraName, extraValue)
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(value)
	b.WriteByte('\n')
}

func writeLabel(b *bytes.Buffer, name, value string) {
	b.WriteString(name)
	b.WriteString(`="`)
	b.WriteString(valueEscaper.Replace(strings.ToValidUTF8(value, "�")))
	b.WriteByte('"')
}

// The format escapes a backslash and a newline in help text, and also a double
// quote in label values.
var (
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
	valueEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
)

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// validName reports whether s matches [a-zA-Z_][a-zA-Z0-9_]*. Metric names may
// also contain colons.
func validName(s string, colons bool) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c == '_', 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z':
		case c == ':' && colons:
		case '0' <= c && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}
