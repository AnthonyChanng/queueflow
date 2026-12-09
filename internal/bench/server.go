package bench

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Load is what the measured work cost, read as the difference between totals
// taken just before the work and just after it.
type Load struct {
	// Seconds is the time between the two readings, by PostgreSQL's clock. It is a
	// little longer than the run's measured span.
	Seconds float64 `json:"seconds"`
	// WALBytes is how far PostgreSQL's write-ahead log advanced. Everything the
	// server wrote counts, so it is only meaningful on a server doing nothing else.
	WALBytes       int64   `json:"wal_bytes"`
	WALBytesPerJob float64 `json:"wal_bytes_per_job"`
	// ServerCPUSeconds is the CPU time every process in PostgreSQL's container
	// used, and ServerThrottledSeconds how long the container's CPU limit held
	// them back. Both come from the container's cgroup, read through PostgreSQL.
	// They are absent when the server is not in a cgroup the benchmark's role may
	// read.
	ServerCPUSeconds       *float64 `json:"server_cpu_seconds,omitempty"`
	ServerThrottledSeconds *float64 `json:"server_cpu_throttled_seconds,omitempty"`
	// ClientCPUSeconds is the CPU time of the benchmark process itself: the
	// workers, the handlers, and the enqueuers. Zero where it is not measured.
	ClientCPUSeconds float64 `json:"client_cpu_seconds,omitempty"`
}

// counters are running totals at one moment.
type counters struct {
	at        time.Time // PostgreSQL's clock
	wal       int64     // bytes of WAL written since the server was created
	cgroup    bool
	cpu       time.Duration // the container's CPU time
	throttled time.Duration
	client    time.Duration
}

// The container's own CPU accounting. PostgreSQL lets a superuser, or a member
// of pg_read_server_files, read it.
const (
	cgroupCPUStat = "/sys/fs/cgroup/cpu.stat"
	cgroupCPUMax  = "/sys/fs/cgroup/cpu.max"
	cgroupMemMax  = "/sys/fs/cgroup/memory.max"
)

func readCounters(ctx context.Context, pool *pgxpool.Pool) (counters, error) {
	var c counters
	err := pool.QueryRow(ctx, `SELECT clock_timestamp(), pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint`).Scan(&c.at, &c.wal)
	if err != nil {
		return c, fmt.Errorf("read PostgreSQL's WAL position: %w", err)
	}
	c.client = processCPU()
	var stat string
	if err := pool.QueryRow(ctx, `SELECT pg_read_file($1)`, cgroupCPUStat).Scan(&stat); err != nil {
		return c, nil // not in a container, or not allowed to look
	}
	fields := cgroupFields(stat)
	usage, ok := fields["usage_usec"]
	if !ok {
		return c, nil
	}
	c.cgroup = true
	c.cpu = time.Duration(usage) * time.Microsecond
	c.throttled = time.Duration(fields["throttled_usec"]) * time.Microsecond
	return c, nil
}

// cgroupFields parses a cgroup "name value" file, one pair per line.
func cgroupFields(text string) map[string]int64 {
	fields := map[string]int64{}
	for line := range strings.Lines(text) {
		name, value, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok {
			continue
		}
		if n, err := strconv.ParseInt(value, 10, 64); err == nil {
			fields[name] = n
		}
	}
	return fields
}

// loadBetween is the cost of what happened between two readings.
func loadBetween(before, after counters, jobs int) Load {
	l := Load{
		Seconds:          after.at.Sub(before.at).Seconds(),
		WALBytes:         after.wal - before.wal,
		ClientCPUSeconds: (after.client - before.client).Seconds(),
	}
	if jobs > 0 {
		l.WALBytesPerJob = float64(l.WALBytes) / float64(jobs)
	}
	if before.cgroup && after.cgroup {
		cpu, throttled := (after.cpu - before.cpu).Seconds(), (after.throttled - before.throttled).Seconds()
		l.ServerCPUSeconds, l.ServerThrottledSeconds = &cpu, &throttled
	}
	return l
}

// cpuLimit parses a cgroup cpu.max file, "quota period" in microseconds, into a
// number of CPUs. It returns 0 when there is no limit.
func cpuLimit(text string) float64 {
	parts := strings.Fields(text)
	if len(parts) != 2 || parts[0] == "max" {
		return 0
	}
	quota, err1 := strconv.ParseFloat(parts[0], 64)
	period, err2 := strconv.ParseFloat(parts[1], 64)
	if err1 != nil || err2 != nil || period <= 0 {
		return 0
	}
	return quota / period
}

// memoryLimit parses a cgroup memory.max file into bytes, or 0 for no limit.
func memoryLimit(text string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// readLimits returns the CPU and memory limits of PostgreSQL's container, or
// zeros when they cannot be read or there are none.
func readLimits(ctx context.Context, pool *pgxpool.Pool) (cpus float64, memoryBytes int64) {
	var cpuMax, memMax string
	if err := pool.QueryRow(ctx, `SELECT pg_read_file($1), pg_read_file($2)`, cgroupCPUMax, cgroupMemMax).Scan(&cpuMax, &memMax); err != nil {
		return 0, 0
	}
	return cpuLimit(cpuMax), memoryLimit(memMax)
}
