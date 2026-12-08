//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/worker"
	"github.com/anthonychanng/queueflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type workerProcess struct {
	cmd    *osexec.Cmd
	logs   *syncBuffer
	exited chan struct{}
	state  *os.ProcessState // set before exited closes
}

// startWorkerProcess builds and starts the real cmd/worker binary against the
// test's schema. The test's cleanup kills it if it is still running.
func startWorkerProcess(t *testing.T, pool *pgxpool.Pool, env ...string) *workerProcess {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "worker")
	build := osexec.Command("go", "build", "-o", bin, "github.com/anthonychanng/queueflow/cmd/worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/worker: %v\n%s", err, out)
	}
	p := &workerProcess{cmd: osexec.Command(bin), logs: &syncBuffer{}, exited: make(chan struct{})}
	// Later entries win, so these override any DATABASE_URL in the environment.
	p.cmd.Env = append(os.Environ(), append([]string{"DATABASE_URL=" + pool.Config().ConnString()}, env...)...)
	p.cmd.Stderr = p.logs
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = p.cmd.Wait()
		p.state = p.cmd.ProcessState
		close(p.exited)
	}()
	t.Cleanup(func() {
		select {
		case <-p.exited:
		default:
			_ = p.cmd.Process.Kill()
			<-p.exited
		}
		if t.Failed() {
			t.Logf("worker process log:\n%s", p.logs.String())
		}
	})
	return p
}

// wait waits for the process to exit and returns how it exited.
func (p *workerProcess) wait(t *testing.T) *os.ProcessState {
	t.Helper()
	select {
	case <-p.exited:
		return p.state
	case <-time.After(30 * time.Second):
		t.Fatal("worker process did not exit within 30s")
		return nil
	}
}

func attemptBy(t *testing.T, pool *pgxpool.Pool, id, workerID, status string) func() bool {
	return func() bool {
		var n int
		if err := pool.QueryRow(t.Context(), `
			SELECT count(*) FROM job_attempts WHERE job_id = $1 AND worker_id = $2 AND status = $3`,
			id, workerID, status).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
}

func TestKilledWorkerProcessJobIsRecovered(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 12)
	s := newStore(t, pool, immediateRetry)
	id := submit(t, s, "demo.sleep", `{"ms":60000}`, 3)
	victim := startWorkerProcess(t, pool, "QUEUEFLOW_WORKER_ID=victim", "QUEUEFLOW_LEASE=1s",
		"QUEUEFLOW_POLL=50ms", "QUEUEFLOW_NOTIFY=false")
	eventually(t, 15*time.Second, "the victim to start the job", attemptBy(t, pool, id, "victim", "running"))

	// SIGKILL: no drain, no release, no last heartbeat.
	if err := victim.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if state := victim.wait(t); state.Success() {
		t.Fatal("killed process reported success")
	}
	killed := time.Now()
	if row := loadJob(t, pool, id); row.status != "running" {
		t.Fatalf("job after the kill = %+v, want still running under the dead worker's lease", row)
	}

	// The rescuer's demo.sleep returns at once, so the test needn't wait a minute.
	fast := catalog.New(catalog.Kind{
		Name:     "demo.sleep",
		Validate: catalog.DemoSleep.Validate,
		Handle: func(context.Context, jobs.Job) (json.RawMessage, error) {
			return json.RawMessage(`{"slept_ms":0}`), nil
		},
	})
	runWorker(t, s, fast, worker.Config{WorkerID: "rescuer", ReapInterval: 50 * time.Millisecond})
	eventually(t, 10*time.Second, "the rescuer to finish the job", statusIs(t, pool, id, "succeeded"))
	t.Logf("kill to success took %s with a 1s lease", time.Since(killed).Round(time.Millisecond))

	if !attemptBy(t, pool, id, "victim", "lease_expired")() || !attemptBy(t, pool, id, "rescuer", "succeeded")() {
		t.Fatalf("attempts = %+v, want the victim's expired and the rescuer's succeeded", loadAttempts(t, pool, id))
	}
}

func TestWorkerProcessDrainsOnSIGTERM(t *testing.T) {
	base := newDatabase(t, true)
	pool := widePool(t, base, 8)
	s := newStore(t, pool, immediateRetry)
	id := submit(t, s, "demo.sleep", `{"ms":700}`, 3)
	proc := startWorkerProcess(t, pool, "QUEUEFLOW_WORKER_ID=graceful", "QUEUEFLOW_POLL=50ms")
	eventually(t, 15*time.Second, "the job to start", attemptBy(t, pool, id, "graceful", "running"))

	if err := proc.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if state := proc.wait(t); !state.Success() {
		t.Fatalf("worker exited with %s after SIGTERM", state)
	}
	if row := loadJob(t, pool, id); row.status != "succeeded" || row.attempts != 1 {
		t.Fatalf("job = %+v, want finished by the draining worker", row)
	}
}

// A worker refuses to start against a schema older than its code.
func TestWorkerProcessRequiresCurrentSchema(t *testing.T) {
	pool := newDatabase(t, false)
	proc := startWorkerProcess(t, pool)
	if state := proc.wait(t); state.Success() {
		t.Fatal("worker started against an unmigrated schema")
	}
	if logs := proc.logs.String(); !strings.Contains(logs, migrations.ErrSchemaBehind.Error()) {
		t.Fatalf("worker exited without reporting the old schema:\n%s", logs)
	}
}
