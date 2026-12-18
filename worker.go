package mantle

import (
	"context"
	"strings"
	"sync"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/queue"
)

// maxErrorWait caps how long the worker waits before trying again when it
// can't reach its queue.
const maxErrorWait = 30 * time.Second

// work runs the queue worker until ctx ends, then waits for the jobs in
// progress up to the server's shutdown timeout. ctx must carry the
// application.
//
// It runs the jobs the way queue:work does, through the framework's own
// worker, but it waits for the queue to wake it rather than sleeping between
// looks. Unlike queue:work, it starts no ticks (the server runs them) and
// doesn't stop for queue:restart, which would only restart it into the same
// code: restart the process instead.
func (h *Mantle) work(ctx context.Context, c *console.Console) error {
	s := h.current()
	q := queue.From(ctx)
	if err := q.CheckConnection(s.connection); err != nil {
		return err
	}
	worker, err := q.Worker(s.connection)
	if err != nil {
		return err
	}

	// A connection mantle can't wake, such as sqs, is still worked: the
	// worker finds its jobs when it polls.
	var woken <-chan struct{}
	blocks := false
	if d := h.wakerFor(s.connection); d != nil {
		woken, blocks = d.ch, d.blocks
	}

	h.worker.Store(true)
	defer h.worker.Store(false)

	slots := make(chan struct{}, s.concurrency)
	// Jobs in progress run to the end when the worker is told to stop.
	jobs := context.WithoutCancel(ctx)
	var running sync.WaitGroup
	errorWait := time.Duration(0)
	wait := func(d time.Duration) {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-woken:
		case <-timer.C:
		}
	}

	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			continue
		}

		job, err := worker.Reserve(ctx, s.queues)
		switch {
		case job == nil && ctx.Err() != nil:
			<-slots
		case err != nil:
			<-slots
			errorWait = min(max(errorWait*2, time.Second), maxErrorWait)
			h.print(func() { c.Errorf("mantle: couldn't reserve a job, trying again in %s: %v", errorWait, err) })
			sleep(ctx, errorWait)
		case job == nil:
			<-slots
			errorWait = 0
			if !blocks {
				wait(s.poll)
			}
		default:
			errorWait = 0
			running.Go(func() {
				defer func() { <-slots }()
				h.process(jobs, worker, job, c)
			})
		}
	}

	return h.finish(ctx, &running, c)
}

// process runs one job and prints how it went, as queue:work does.
func (h *Mantle) process(ctx context.Context, worker *queue.Worker, job queue.Reserved, c *console.Console) {
	processed, err := worker.Process(ctx, job)
	if err != nil {
		h.print(func() { c.Errorf("mantle: a job couldn't be settled: %v", err) })
		return
	}
	h.processed.Add(1)
	if processed.Outcome == queue.Failed {
		h.failed.Add(1)
	}
	if c.Verbosity == console.Quiet {
		return
	}

	line := strings.TrimPrefix(processed.Name, "app/")
	if processed.Outcome != queue.Succeeded {
		line += " " + processed.Outcome.String()
	}
	line += "  " + processed.Duration.Round(time.Millisecond).String()
	if processed.Err != nil {
		line += "\n" + processed.Err.Error()
	}
	h.print(func() {
		switch processed.Outcome {
		case queue.Succeeded:
			c.Success(line)
		case queue.Retrying:
			c.Warn(line)
		case queue.Failed:
			c.Error(line)
		default:
			c.Info(line)
		}
	})
}

// finish waits for the jobs in progress up to the server's shutdown timeout.
// A job still running then is left to its reservation, which lapses, so the
// job runs again on the next start.
func (h *Mantle) finish(ctx context.Context, running *sync.WaitGroup, c *console.Console) error {
	done := make(chan struct{})
	go func() {
		running.Wait()
		close(done)
	}()

	timeout := config.From(ctx).Server.ShutdownTimeout
	select {
	case <-done:
	case <-time.After(timeout):
		h.print(func() { c.Warnf("mantle: stopped waiting for the jobs in progress after %s.", timeout) })
	}

	return nil
}

// print keeps the worker's lines whole when jobs finish together.
func (h *Mantle) print(write func()) {
	h.printing.Lock()
	defer h.printing.Unlock()
	write()
}

func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
