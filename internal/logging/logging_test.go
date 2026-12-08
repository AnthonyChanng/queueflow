package logging_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/logging"
)

func TestNewFiltersByLevel(t *testing.T) {
	cases := []struct {
		level string
		want  []string // messages that get through
	}{
		{"", []string{"info", "warn", "error"}},
		{"debug", []string{"debug", "info", "warn", "error"}},
		{"INFO", []string{"info", "warn", "error"}},
		{"Warn", []string{"warn", "error"}},
		{"error", []string{"error"}},
	}
	for _, tc := range cases {
		t.Run("level "+tc.level, func(t *testing.T) {
			var out bytes.Buffer
			log, err := logging.New(&out, tc.level)
			if err != nil {
				t.Fatal(err)
			}
			log.Debug("debug")
			log.Info("info", "job_id", "j1", "attempt", 2)
			log.Warn("warn")
			log.Error("error")

			var got []string
			for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatalf("log line is not JSON: %q", line)
				}
				got = append(got, entry["msg"].(string))
				if entry["msg"] == "info" && (entry["job_id"] != "j1" || entry["attempt"] != float64(2)) {
					t.Fatalf("attributes were not written as fields: %v", entry)
				}
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("logged %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewRejectsAnUnknownLevel(t *testing.T) {
	if _, err := logging.New(&bytes.Buffer{}, "verbose"); err == nil || !strings.Contains(err.Error(), `"verbose"`) {
		t.Fatalf("error = %v, want one naming the bad level", err)
	}
}

func TestTimesAreWrittenInUTC(t *testing.T) {
	// Whatever zone the process runs in, the line's time ends in Z.
	previous := time.Local
	time.Local = time.FixedZone("UTC-5", -5*60*60)
	defer func() { time.Local = previous }()

	var out bytes.Buffer
	log, err := logging.New(&out, "")
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	log.Info("job succeeded", "job_id", "j1")
	var entry struct {
		Time string `json:"time"`
	}
	if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	logged, err := time.Parse(time.RFC3339Nano, entry.Time)
	if err != nil || !strings.HasSuffix(entry.Time, "Z") {
		t.Fatalf("time = %q, %v; want an RFC 3339 time in UTC", entry.Time, err)
	}
	if logged.Before(before.Add(-time.Second)) || logged.After(before.Add(time.Minute)) {
		t.Fatalf("time = %s, want about %s", logged, before.UTC())
	}
}
