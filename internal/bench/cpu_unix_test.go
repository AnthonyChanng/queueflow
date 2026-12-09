//go:build unix

package bench

import (
	"testing"
	"time"
)

func TestProcessCPUGrowsWithWork(t *testing.T) {
	before := processCPU()
	deadline := time.Now().Add(50 * time.Millisecond)
	n := 0
	for time.Now().Before(deadline) {
		n++
	}
	if after := processCPU(); after <= before {
		t.Errorf("CPU time went from %s to %s over %d loop turns", before, after, n)
	}
}
