// Command api serves QueueFlow's HTTP API, including GET /metrics with the number
// of jobs in each state. It reads DATABASE_URL, QUEUEFLOW_HTTP_ADDR (default
// 127.0.0.1:8080), QUEUEFLOW_NOTIFY (default true: each new job notifies
// listening workers), and QUEUEFLOW_LOG_LEVEL (default info). It stops
// gracefully on SIGINT or SIGTERM.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/anthonychanng/queueflow/internal/api"
	"github.com/anthonychanng/queueflow/internal/catalog"
	"github.com/anthonychanng/queueflow/internal/jobs"
	"github.com/anthonychanng/queueflow/internal/logging"
	"github.com/anthonychanng/queueflow/internal/metrics"
	"github.com/anthonychanng/queueflow/internal/store"
)

const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger, err := logging.New(os.Stderr, os.Getenv("QUEUEFLOW_LOG_LEVEL"))
	if err != nil {
		return fmt.Errorf("QUEUEFLOW_LOG_LEVEL: %w", err)
	}
	addr := os.Getenv("QUEUEFLOW_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	var opts []store.Option
	if v := os.Getenv("QUEUEFLOW_NOTIFY"); v == "" {
		opts = append(opts, store.WithNotify())
	} else if notify, err := strconv.ParseBool(v); err != nil {
		return fmt.Errorf("QUEUEFLOW_NOTIFY=%q: %w", v, err)
	} else if notify {
		opts = append(opts, store.WithNotify())
	}

	pool, err := store.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	s, err := store.New(pool, jobs.DefaultBackoff(), opts...)
	if err != nil {
		return err
	}
	reg := metrics.NewRegistry()
	api.RegisterQueueDepth(reg, s)
	server := &http.Server{
		Addr: addr,
		Handler: api.New(s, catalog.Default(), api.PostgresReady(pool), logger,
			api.WithMetrics(reg.Handler(logger))),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	served := make(chan error, 1)
	go func() { served <- server.ListenAndServe() }()
	logger.Info("listening", "addr", addr)

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	logger.Info("shutting down")
	// Finish in-flight requests, but not forever. Every response already sent was
	// sent after its job committed, so stopping loses no accepted job.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shut down HTTP server: %w", err)
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
