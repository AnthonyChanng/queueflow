package bench

import (
	"math"
	"slices"
	"time"
)

// Dist summarizes a set of durations, in milliseconds.
type Dist struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
	Max float64 `json:"max_ms"`
}

// quantile returns the q-quantile of sorted values by the nearest-rank method:
// the smallest value with at least q of the values at or below it. It returns an
// observed value, never one interpolated between two. sorted must be ascending
// and not empty, and q must be in (0, 1].
func quantile(sorted []float64, q float64) float64 {
	rank := int(math.Ceil(q * float64(len(sorted))))
	return sorted[max(rank, 1)-1]
}

// distOf summarizes durations. It sorts d. The zero Dist means there were none.
func distOf(d []time.Duration) Dist {
	if len(d) == 0 {
		return Dist{}
	}
	ms := make([]float64, len(d))
	for i, v := range d {
		ms[i] = float64(v) / float64(time.Millisecond)
	}
	slices.Sort(ms)
	return Dist{P50: quantile(ms, 0.50), P95: quantile(ms, 0.95), P99: quantile(ms, 0.99), Max: ms[len(ms)-1]}
}

// Spread is the median and the range of one measure over repeated runs.
type Spread struct {
	Median, Min, Max float64
	N                int
}

// spreadOf returns the median, minimum, and maximum of values. With an even
// count the median is the mean of the middle two.
func spreadOf(values []float64) Spread {
	if len(values) == 0 {
		return Spread{}
	}
	sorted := slices.Sorted(slices.Values(values))
	mid := len(sorted) / 2
	median := sorted[mid]
	if len(sorted)%2 == 0 {
		median = (sorted[mid-1] + sorted[mid]) / 2
	}
	return Spread{Median: median, Min: sorted[0], Max: sorted[len(sorted)-1], N: len(sorted)}
}
