package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestShutdownStorageParallelRunsConcurrently(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sleepFn := func(d time.Duration, retErr error) func(context.Context) error {
		return func(ctx context.Context) error {
			select {
			case <-time.After(d):
				return retErr
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	started := time.Now()
	shutdownStorageParallel(
		2*time.Second,
		sleepFn(150*time.Millisecond, nil),
		sleepFn(150*time.Millisecond, errors.New("expected-err")),
		logger,
	)
	elapsed := time.Since(started)
	if elapsed >= 260*time.Millisecond {
		t.Fatalf("storage shutdowns appeared sequential: elapsed=%v (want < 260ms)", elapsed)
	}
}
