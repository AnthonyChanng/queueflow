// Command queueflow is the operator's tool: enqueue, stats, inspect, retry,
// cancel, and migrate. It reads DATABASE_URL and acts on the database directly,
// through the same store the API and the workers use. Run it with no arguments
// for the list of commands.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/anthonychanng/queueflow/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Run(ctx, os.Args[1:], cli.Env{
		Getenv: os.Getenv, Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr,
	})
	stop()
	os.Exit(code)
}
