// Command worker runs QueueFlow job handlers. It reads DATABASE_URL and these
// optional settings:
//
//	QUEUEFLOW_QUEUE        queue to claim from (default "default")
//	QUEUEFLOW_WORKER_ID    name recorded on attempts (default host-pid-random)
//	QUEUEFLOW_CONCURRENCY  handlers at once (default 4)
//	QUEUEFLOW_BATCH        most jobs per claim (default the concurrency)
//	QUEUEFLOW_LEASE        lease duration, such as 30s (default 30s)
//	QUEUEFLOW_POLL         idle poll interval (default 1s)
//	QUEUEFLOW_REAP         lease recovery interval (default 5s)
//	QUEUEFLOW_DRAIN        shutdown drain timeout (default 10s)
//	QUEUEFLOW_NOTIFY       listen for new-job notifications (default true)
//
// The first SIGINT or SIGTERM starts a graceful shutdown; a second one exits at
// once. Jobs a killed worker was running are retried after their leases expire.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/internal/worker"
	"github.com/anthonychanng/queueflow/migrations"
)

// Connections beyond one per handler: the claim loop, the listener, and lease
// recovery.
const extraConns = 3

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		stop() // restore default handling, so a second signal ends the process
	}()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	cfg, err := configFromEnv()
	if err != nil {
		return err
	}
	cfg.Logger = logger
	concurrency := cfg.Concurrency
	if concurrency == 0 {
		concurrency = worker.DefaultConcurrency
	}
	if concurrency < 1 || concurrency > worker.MaxConcurrency {
		return fmt.Errorf("QUEUEFLOW_CONCURRENCY must be 1 to %d", worker.MaxConcurrency)
	}

	pool, err := store.OpenSized(ctx, os.Getenv("DATABASE_URL"), int32(concurrency+extraConns))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrations.CheckCurrent(ctx, pool); err != nil {
		return err
	}
	s, err := store.New(pool, jobs.DefaultBackoff())
	if err != nil {
		return err
	}
	w, err := worker.New(s, catalog.Default(), cfg)
	if err != nil {
		return err
	}
	return w.Run(ctx)
}

func configFromEnv() (worker.Config, error) {
	cfg := worker.Config{
		Queue:    os.Getenv("QUEUEFLOW_QUEUE"),
		WorkerID: os.Getenv("QUEUEFLOW_WORKER_ID"),
		Notify:   true,
	}
	var err error
	set := func(name string, parse func(string) error) {
		if v := os.Getenv(name); v != "" && err == nil {
			if perr := parse(v); perr != nil {
				err = fmt.Errorf("%s=%q: %w", name, v, perr)
			}
		}
	}
	intVar := func(dst *int) func(string) error {
		return func(v string) (e error) { *dst, e = strconv.Atoi(v); return e }
	}
	durationVar := func(dst *time.Duration) func(string) error {
		return func(v string) (e error) { *dst, e = time.ParseDuration(v); return e }
	}
	set("QUEUEFLOW_CONCURRENCY", intVar(&cfg.Concurrency))
	set("QUEUEFLOW_BATCH", intVar(&cfg.BatchSize))
	set("QUEUEFLOW_LEASE", durationVar(&cfg.Lease))
	set("QUEUEFLOW_POLL", durationVar(&cfg.PollInterval))
	set("QUEUEFLOW_REAP", durationVar(&cfg.ReapInterval))
	set("QUEUEFLOW_DRAIN", durationVar(&cfg.DrainTimeout))
	set("QUEUEFLOW_NOTIFY", func(v string) (e error) { cfg.Notify, e = strconv.ParseBool(v); return e })
	return cfg, err
}
