package bench

import (
	"slices"
	"testing"
	"time"
)

func TestQuantileIsTheNearestRank(t *testing.T) {
	hundred := make([]float64, 100)
	for i := range hundred {
		hundred[i] = float64(i + 1)
	}
	for _, tc := range []struct {
		name   string
		sorted []float64
		q      float64
		want   float64
	}{
		{"median of 100", hundred, 0.50, 50},
		{"p95 of 100", hundred, 0.95, 95},
		{"p99 of 100", hundred, 0.99, 99},
		{"the largest", hundred, 1, 100},
		{"a quantile below the first rank", hundred, 0.001, 1},
		{"median of three is the middle one", []float64{1, 2, 30}, 0.50, 2},
		{"p99 of three is the largest", []float64{1, 2, 30}, 0.99, 30},
		{"median of two is the lower, never a value between", []float64{1, 9}, 0.50, 1},
		{"one value", []float64{7}, 0.99, 7},
	} {
		if got := quantile(tc.sorted, tc.q); got != tc.want {
			t.Errorf("%s: quantile = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDistOfSummarizesInMilliseconds(t *testing.T) {
	d := make([]time.Duration, 0, 200)
	for i := 200; i >= 1; i-- { // not sorted
		d = append(d, time.Duration(i)*time.Millisecond)
	}
	if got, want := distOf(d), (Dist{P50: 100, P95: 190, P99: 198, Max: 200}); got != want {
		t.Errorf("distOf = %+v, want %+v", got, want)
	}
	if got := distOf([]time.Duration{1500 * time.Microsecond}); got != (Dist{P50: 1.5, P95: 1.5, P99: 1.5, Max: 1.5}) {
		t.Errorf("distOf of one value = %+v", got)
	}
	if got := distOf(nil); got != (Dist{}) {
		t.Errorf("distOf of nothing = %+v, want zero", got)
	}
}

func TestSpreadOfIsMedianAndRange(t *testing.T) {
	odd := []float64{30, 10, 20}
	if got, want := spreadOf(odd), (Spread{Median: 20, Min: 10, Max: 30, N: 3}); got != want {
		t.Errorf("spreadOf(odd) = %+v, want %+v", got, want)
	}
	if !slices.Equal(odd, []float64{30, 10, 20}) {
		t.Errorf("spreadOf reordered its input: %v", odd)
	}
	if got, want := spreadOf([]float64{4, 1, 3, 2}), (Spread{Median: 2.5, Min: 1, Max: 4, N: 4}); got != want {
		t.Errorf("spreadOf(even) = %+v, want %+v", got, want)
	}
	if got := spreadOf(nil); got != (Spread{}) {
		t.Errorf("spreadOf of nothing = %+v, want zero", got)
	}
}
