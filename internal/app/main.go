package app

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

// Main runs fn with a context cancelled on SIGINT/SIGTERM and exits non-zero
// on error.
func Main(fn func(ctx context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := fn(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
