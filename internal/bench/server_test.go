package bench

import (
	"testing"
	"time"
)

func TestCgroupFiles(t *testing.T) {
	stat := "usage_usec 432784408\nuser_usec 234959902\nsystem_usec 197824506\nnr_periods 12\nnr_throttled 3\nthrottled_usec 1500000\nnot a pair\nburst x\n"
	fields := cgroupFields(stat)
	if fields["usage_usec"] != 432784408 || fields["throttled_usec"] != 1500000 || len(fields) != 6 {
		t.Errorf("cgroupFields = %v", fields)
	}
	for text, want := range map[string]float64{
		"400000 100000\n": 4, "150000 100000": 1.5, "max 100000\n": 0, "": 0, "400000": 0, "x y": 0, "100 0": 0,
	} {
		if got := cpuLimit(text); got != want {
			t.Errorf("cpuLimit(%q) = %v, want %v", text, got, want)
		}
	}
	for text, want := range map[string]int64{"2147483648\n": 2 << 30, "max\n": 0, "": 0} {
		if got := memoryLimit(text); got != want {
			t.Errorf("memoryLimit(%q) = %v, want %v", text, got, want)
		}
	}
}

func TestLoadIsTheDifferenceBetweenTwoReadings(t *testing.T) {
	start := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	before := counters{at: start, wal: 1_000_000, cgroup: true, cpu: 10 * time.Second, throttled: time.Second, client: 2 * time.Second}
	after := counters{at: start.Add(4 * time.Second), wal: 3_000_000, cgroup: true, cpu: 22 * time.Second, throttled: 3 * time.Second, client: 5 * time.Second}
	got := loadBetween(before, after, 1000)
	if got.Seconds != 4 || got.WALBytes != 2_000_000 || got.WALBytesPerJob != 2000 || got.ClientCPUSeconds != 3 {
		t.Errorf("load = %+v", got)
	}
	if got.ServerCPUSeconds == nil || *got.ServerCPUSeconds != 12 || got.ServerThrottledSeconds == nil || *got.ServerThrottledSeconds != 2 {
		t.Errorf("server CPU = %v, throttled = %v, want 12 and 2", got.ServerCPUSeconds, got.ServerThrottledSeconds)
	}
	if server, ok := cores(got.ServerCPUSeconds, got.Seconds); !ok || server != 3 {
		t.Errorf("CPUs in use = %v, %v, want 3", server, ok)
	}

	// A server whose cgroup cannot be read reports no CPU time, not zero.
	after.cgroup = false
	got = loadBetween(before, after, 1000)
	if got.ServerCPUSeconds != nil || got.ServerThrottledSeconds != nil {
		t.Errorf("unreadable server CPU reported as %v", got.ServerCPUSeconds)
	}
	if _, ok := cores(got.ServerCPUSeconds, got.Seconds); ok {
		t.Error("CPUs in use has a value with no CPU reading")
	}
}
