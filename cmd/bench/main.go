// Command bench measures QueueFlow against the PostgreSQL named by
// QUEUEFLOW_BENCH_DATABASE_URL, and runs its chaos test. Run "bench help" for
// the commands. docs/benchmarks.md records the results and how to repeat them.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/anthonychanng/queueflow/internal/bench"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(bench.ExitFail)
	}
	code := bench.Main(ctx, os.Args[1:], bench.Env{
		Getenv: os.Getenv, Stdout: os.Stdout, Stderr: os.Stderr, Executable: self,
	})
	stop()
	os.Exit(code)
}
