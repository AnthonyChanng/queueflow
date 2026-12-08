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
//	QUEUEFLOW_METRICS_ADDR address to serve GET /metrics on, such as
//	                       127.0.0.1:9100 (default: not served)
//	QUEUEFLOW_LOG_LEVEL    debug, info, warn, or error (default info)
//
// The first SIGINT or SIGTERM starts a graceful shutdown; a second one exits at
// once. Jobs a killed worker was running are retried after their leases expire.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/logging"
	"github.com/anthonychanng/queueflow/internal/metrics"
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
	logger, err := logging.New(os.Stderr, os.Getenv("QUEUEFLOW_LOG_LEVEL"))
	if err != nil {
		return fmt.Errorf("QUEUEFLOW_LOG_LEVEL: %w", err)
	}

	cfg, err := configFromEnv()
	if err != nil {
		return err
	}
	cfg.Logger = logger
	cfg.Metrics = metrics.NewRegistry()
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
	stopMetrics, err := serveMetrics(os.Getenv("QUEUEFLOW_METRICS_ADDR"), cfg.Metrics, logger)
	if err != nil {
		return err
	}
	// Deferred, so the metrics stay readable while the worker drains.
	defer stopMetrics()
	return w.Run(ctx)
}

// serveMetrics serves reg at GET /metrics on addr until the returned function is
// called. An empty addr serves nothing: several workers on one host cannot share
// a default port. It listens before returning, so a bad or busy address stops the
// worker at startup instead of being found at the first scrape.
func serveMetrics(addr string, reg *metrics.Registry, log *slog.Logger) (stop func(), err error) {
	if addr == "" {
		return func() {}, nil
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("QUEUEFLOW_METRICS_ADDR=%q: %w", addr, err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", reg.Handler(log))
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server stopped", "error", err)
		}
	}()
	// The address as bound, so port 0 can be used and the chosen port found here.
	log.Info("metrics listening", "addr", listener.Addr().String())
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx) // the process is exiting; nothing depends on this
	}, nil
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
