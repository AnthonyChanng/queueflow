package worker

import (
	"bytes"
	"strings"
	"testing"

	"github.com/anthonychanng/queueflow/internal/metrics"
)

func TestKindLabelIsLimitedToTheCatalog(t *testing.T) {
	// A catalog may itself have a kind called "other". It shares the label with
	// kinds the catalog lacks, so the label still has a fixed set of values.
	m := newInstruments(metrics.NewRegistry(), "default", []string{"numbers.aggregate", "other"})
	for kind, want := range map[string]string{
		"numbers.aggregate": "numbers.aggregate",
		"other":             "other",
		"unknown.kind":      "other",
		"":                  "other",
		`x",outcome="dead`:  "other",
	} {
		if got := m.kindLabel(kind); got != want {
			t.Errorf("kindLabel(%q) = %q, want %q", kind, got, want)
		}
	}
}

func TestEverySeriesExistsBeforeTheFirstJob(t *testing.T) {
	reg := metrics.NewRegistry()
	m := newInstruments(reg, "mail", []string{"a", "b"})
	page := func() string {
		var out bytes.Buffer
		if err := reg.WriteText(t.Context(), &out); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	before := page()
	// 3 kind labels (a, b, other) times 6 outcomes.
	if n := strings.Count(before, "queueflow_jobs_processed_total{"); n != 18 {
		t.Errorf("%d processed series at start, want 18", n)
	}
	for _, want := range []string{
		`queueflow_jobs_processed_total{queue="mail",kind="other",outcome="lease_lost"} 0`,
		`queueflow_leases_recovered_total{result="requeued"} 0`,
		`queueflow_leases_recovered_total{result="dead"} 0`,
		`queueflow_job_wait_seconds_count{queue="mail"} 0`,
		`queueflow_claim_batch_size_count{queue="mail"} 0`,
		`queueflow_handler_duration_seconds_count{queue="mail",kind="a"} 0`,
	} {
		if !strings.Contains(before, want+"\n") {
			t.Errorf("the first scrape lacks %s", want)
		}
	}
	// No handler runs for a kind the catalog lacks, so it has no duration series.
	if strings.Contains(before, `queueflow_handler_duration_seconds_count{queue="mail",kind="other"}`) {
		t.Error("a handler duration series exists for kinds that have no handler")
	}

	for _, outcome := range outcomes {
		m.finished("a", outcome)
		m.finished("never.registered", outcome)
	}
	if after := page(); strings.Count(after, "\n") != strings.Count(before, "\n") {
		t.Errorf("the page grew from %d to %d lines after jobs finished", strings.Count(before, "\n"), strings.Count(after, "\n"))
	}
}
