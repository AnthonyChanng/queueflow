package bench

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// A clock that moves by more than this against the process's steady clock was
// stepped. That happens when the machine sleeps: on wake, the host's wall clock
// and the database container's clock both jump. Leases are measured on the
// database's clock, so a run that saw a step measured the step, not the queue.
const clockStepLimit = 500 * time.Millisecond

// A sample that took longer than this to come back says little about when the
// database read its clock, so it is not used to judge a step.
const slowSample = 250 * time.Millisecond

// WaitShare is how often sampled sessions were found in one state.
type WaitShare struct {
	What    string  `json:"what"`
	Samples int     `json:"samples"`
	Share   float64 `json:"share"` // of the sessions that were not idle
}

// The states the watcher names itself. Any other is a PostgreSQL wait event,
// written as type:event.
const (
	stateCPU = "running on a CPU"
	// PostgreSQL calls this "idle in transaction": the session holds a transaction
	// open and is waiting for the client to send its next statement. It is the
	// cost of a transaction that takes several round trips.
	stateBetween = "in a transaction, waiting for the client"
	stateIdle    = "idle"
)

// watcher samples, on its own connection, what the benchmark's sessions are
// doing and whether a clock was stepped.
type watcher struct {
	pool     *pgxpool.Pool
	interval time.Duration

	mu      sync.Mutex
	waits   map[string]int // only while sampling is on
	idle    int
	sample  bool
	steps   []string
	stopped chan struct{}
	stop    context.CancelFunc
}

// One row per state. A session that is active with no wait event is using a
// CPU, or waiting for one. An idle session has no work: a pooled connection
// between two calls, or a worker's listener.
const watchSQL = `
SELECT CASE
         WHEN state = 'active' AND wait_event IS NULL THEN '` + stateCPU + `'
         WHEN state = 'active' THEN wait_event_type || ':' || wait_event
         WHEN state = 'idle' THEN '` + stateIdle + `'
         WHEN state = 'idle in transaction' THEN '` + stateBetween + `'
         ELSE coalesce(state, 'unknown')
       END, count(*), clock_timestamp()
FROM pg_stat_activity
WHERE datname = current_database() AND application_name = $1
GROUP BY 1
UNION ALL
SELECT 'none', 0, clock_timestamp()`

func startWatcher(pool *pgxpool.Pool, interval time.Duration) *watcher {
	ctx, cancel := context.WithCancel(context.Background())
	w := &watcher{pool: pool, interval: interval, waits: map[string]int{}, stopped: make(chan struct{}), stop: cancel}
	go w.run(ctx)
	return w
}

func (w *watcher) run(ctx context.Context) {
	defer close(w.stopped)
	start := time.Now()
	wall0 := start.Round(0) // the wall clock reading alone, without the steady one
	var db0 time.Time
	var hostDrift, dbDrift time.Duration
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// The host's wall clock against its steady clock. On macOS the steady clock
		// stops during sleep and the wall clock does not.
		now := time.Now()
		drift := now.Round(0).Sub(wall0) - now.Sub(start)
		if d := drift - hostDrift; d > clockStepLimit || d < -clockStepLimit {
			w.addStep(fmt.Sprintf("the host's clock moved by %s", d.Round(time.Millisecond)))
		}
		hostDrift = drift

		sent := time.Now()
		counts, dbNow, err := w.query(ctx)
		took := time.Since(sent)
		if err != nil {
			continue // the next sample will do; a lasting failure shows up in the run itself
		}
		if took < slowSample {
			at := sent.Add(took / 2).Sub(start)
			if db0.IsZero() {
				db0 = dbNow.Add(-at)
			}
			drift := dbNow.Sub(db0) - at
			if d := drift - dbDrift; d > clockStepLimit || d < -clockStepLimit {
				w.addStep(fmt.Sprintf("the database's clock moved by %s", d.Round(time.Millisecond)))
			}
			dbDrift = drift
		}
		w.mu.Lock()
		if w.sample {
			for what, n := range counts {
				if what == stateIdle {
					w.idle += n
				} else {
					w.waits[what] += n
				}
			}
		}
		w.mu.Unlock()
	}
}

func (w *watcher) query(ctx context.Context) (map[string]int, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows, err := w.pool.Query(ctx, watchSQL, appWork)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rows.Close()
	counts := map[string]int{}
	var dbNow time.Time
	for rows.Next() {
		var what string
		var n int
		if err := rows.Scan(&what, &n, &dbNow); err != nil {
			return nil, time.Time{}, err
		}
		if n > 0 {
			counts[what] += n
		}
	}
	return counts, dbNow, rows.Err()
}

func (w *watcher) addStep(s string) {
	w.mu.Lock()
	w.steps = append(w.steps, s)
	w.mu.Unlock()
}

// sampling turns the tally of session states on or off. Clock checks always run.
func (w *watcher) sampling(on bool) {
	w.mu.Lock()
	w.sample = on
	w.mu.Unlock()
}

// finish stops the watcher and returns what it saw: the states of sessions that
// were not idle, most common first; how many samples found a session idle; and
// any clock steps.
func (w *watcher) finish() (waits []WaitShare, idle int, steps []string) {
	w.stop()
	<-w.stopped
	w.mu.Lock()
	defer w.mu.Unlock()
	total := 0
	for _, n := range w.waits {
		total += n
	}
	for what, n := range w.waits {
		waits = append(waits, WaitShare{What: what, Samples: n, Share: float64(n) / float64(total)})
	}
	sort.Slice(waits, func(i, j int) bool {
		if waits[i].Samples != waits[j].Samples {
			return waits[i].Samples > waits[j].Samples
		}
		return waits[i].What < waits[j].What
	})
	return waits, w.idle, w.steps
}
