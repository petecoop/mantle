package mantle

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"go.laravel.com/console"
)

func TestAStuckScheduledTaskDoesNotHoldUpShutdown(t *testing.T) {
	h := New()
	ctx, cancel := context.WithCancel(context.Background())
	stuck := make(chan struct{})
	defer close(stuck)

	var output bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- h.schedule(ctx, console.New(nil, &output, &output), 50*time.Millisecond, func() error {
			<-stuck
			return nil
		})
	}()
	waitFor(t, h.scheduler.Load)
	select {
	case <-done:
		t.Fatal("the scheduler stopped before it was told to")
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the scheduler still waits for the stuck task")
	}
	if !strings.Contains(output.String(), "stopped waiting for the scheduled tasks") {
		t.Errorf("got output %q, want a warning", output.String())
	}
}

func TestShutdownWaitsForScheduledTasksWithinTheTimeout(t *testing.T) {
	h := New()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	finished := errors.New("finished")
	err := h.schedule(ctx, console.New(nil, io.Discard, io.Discard), 5*time.Second, func() error {
		time.Sleep(50 * time.Millisecond)
		return finished
	})
	if !errors.Is(err, finished) {
		t.Errorf("got %v, want the scheduler's own result", err)
	}
}
