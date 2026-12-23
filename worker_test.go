package mantle

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/queue"
)

// Noted is a job that tells the test it ran.
type Noted struct {
	Test string
	N    int
}

var (
	notesMu sync.Mutex
	notes   = map[string]chan int{}
)

func (j Noted) Handle(ctx context.Context) error {
	notesMu.Lock()
	ch := notes[j.Test]
	notesMu.Unlock()
	ch <- j.N

	return nil
}

// noted returns the channel that the test's Noted jobs report on.
func noted(t *testing.T) chan int {
	ch := make(chan int, 16)
	notesMu.Lock()
	notes[t.Name()] = ch
	notesMu.Unlock()
	t.Cleanup(func() {
		notesMu.Lock()
		delete(notes, t.Name())
		notesMu.Unlock()
	})

	return ch
}

// newApp builds an application on a fresh SQLite database with the queue's
// tables, installing h unless it's nil.
func newApp(t *testing.T, database string, h *Mantle, vars map[string]string) *laravel.App {
	t.Helper()
	env := map[string]string{
		"APP_ENV":          "local",
		"APP_KEY":          "base64:" + "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
		"DATABASE_URL":     "sqlite:" + database,
		"QUEUE_CONNECTION": "database",
		"LOG_CHANNEL":      "null",
	}
	for k, v := range vars {
		env[k] = v
	}
	options := laravel.Options{
		Env:     config.NewEnv(env),
		Drivers: []db.Driver{sqlite.Driver},
		Jobs:    []any{Noted{}},
	}
	if h != nil {
		options.Packages = []laravel.Package{h}
	}
	app, err := laravel.New(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { app.Close() })
	if h != nil {
		h.bind(app.Context(context.Background()))
	}

	return app
}

// startWorker runs h's worker until the test ends, and waits for it to stop.
func startWorker(t *testing.T, app *laravel.App, h *Mantle) {
	t.Helper()
	ctx, cancel := context.WithCancel(app.Context(context.Background()))
	done := make(chan error, 1)
	go func() { done <- h.work(ctx, console.New(nil, io.Discard, io.Discard)) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitFor(t, h.worker.Load)
}

func database(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "database.sqlite")
	app := newApp(t, path, nil, nil)
	if err := queue.CreateTables(app.Context(context.Background())); err != nil {
		t.Fatal(err)
	}

	return path
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// expect waits for the job numbered n and returns how long it took.
func expect(t *testing.T, ch chan int, n int, within time.Duration) time.Duration {
	t.Helper()
	started := time.Now()
	select {
	case got := <-ch:
		if got != n {
			t.Fatalf("job %d ran, want job %d", got, n)
		}
	case <-time.After(within):
		t.Fatalf("job %d didn't run within %s", n, within)
	}

	return time.Since(started)
}

func TestADispatchWakesTheWorker(t *testing.T) {
	path := database(t)
	// A poll this long means only waking can start the job in time.
	h := New(WithoutSockets(), WithoutScheduler(), WorkerPoll(time.Minute))
	app := newApp(t, path, h, nil)
	startWorker(t, app, h)
	ch := noted(t)
	ctx := app.Context(context.Background())

	for n := range 3 {
		if _, err := queue.Dispatch(ctx, Noted{Test: t.Name(), N: n}); err != nil {
			t.Fatal(err)
		}
		took := expect(t, ch, n, time.Second)
		t.Logf("job %d started %s after its dispatch", n, took)
	}
	// The job reports before the worker settles it.
	waitFor(t, func() bool { return h.Stats().Processed == 3 })
}

func TestADelayedJobWakesTheWorkerWhenItsDue(t *testing.T) {
	path := database(t)
	h := New(WithoutSockets(), WithoutScheduler(), WorkerPoll(time.Minute))
	app := newApp(t, path, h, nil)
	startWorker(t, app, h)
	ch := noted(t)

	delay := 400 * time.Millisecond
	if _, err := queue.Delay(delay).Dispatch(app.Context(context.Background()), Noted{Test: t.Name(), N: 1}); err != nil {
		t.Fatal(err)
	}
	took := expect(t, ch, 1, 2*time.Second)
	if took < delay-50*time.Millisecond {
		t.Fatalf("the job ran after %s, before its %s delay", took, delay)
	}
	t.Logf("the job delayed by %s started after %s", delay, took)
}

func TestTheWorkerPollsForJobsFromOtherProcesses(t *testing.T) {
	path := database(t)
	h := New(WithoutSockets(), WithoutScheduler(), WorkerPoll(200*time.Millisecond))
	app := newApp(t, path, h, nil)
	startWorker(t, app, h)
	ch := noted(t)

	// Another process, such as a console command, has its own application,
	// whose dispatches can't wake this one's worker.
	other := newApp(t, path, nil, nil)
	if _, err := queue.Dispatch(other.Context(context.Background()), Noted{Test: t.Name(), N: 7}); err != nil {
		t.Fatal(err)
	}
	took := expect(t, ch, 7, 2*time.Second)
	t.Logf("the other process's job started after %s", took)
}

func TestTheWorkerRunsJobsConcurrently(t *testing.T) {
	path := database(t)
	h := New(WithoutSockets(), WithoutScheduler(), WorkerConcurrency(3), WorkerPoll(time.Minute))
	app := newApp(t, path, h, nil)
	startWorker(t, app, h)
	ch := noted(t)

	ctx := app.Context(context.Background())
	if _, err := queue.Bulk(ctx, Noted{Test: t.Name(), N: 1}, Noted{Test: t.Name(), N: 2}, Noted{Test: t.Name(), N: 3}); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for range 3 {
		select {
		case n := <-ch:
			seen[n] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("only jobs %v ran", seen)
		}
	}
}

func TestTheEnvironmentOverridesTheOptions(t *testing.T) {
	path := database(t)
	h := New(WithoutScheduler(), WorkerConcurrency(2))
	newApp(t, path, h, map[string]string{
		"MANTLE_SCHEDULER":          "true",
		"MANTLE_WORKER_QUEUES":      "high,default",
		"MANTLE_WORKER_CONCURRENCY": "5",
		"MANTLE_WORKER_POLL":        "750ms",
	})

	s := h.current()
	if !s.scheduler || s.concurrency != 5 || s.poll != 750*time.Millisecond || len(s.queues) != 2 || s.queues[0] != "high" {
		t.Fatalf("settings = %+v", s)
	}
	if s.connection != "database" {
		t.Fatalf("connection = %q, want the default, database", s.connection)
	}
}

func TestTheWorkersConnectionAndQueuesAreSetSeparately(t *testing.T) {
	path := database(t)
	sync := map[string]string{"QUEUE_CONNECTION": "sync"}
	for name, test := range map[string]struct {
		options    []Option
		connection string
		queues     []string
	}{
		"connection": {[]Option{WorkerConnection("database")}, "database", []string{"default"}},
		"queues":     {[]Option{WorkerQueues("high", "default")}, "sync", []string{"high", "default"}},
		"both":       {[]Option{WorkerQueues("high", "default"), WorkerConnection("database")}, "database", []string{"high", "default"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := New(test.options...)
			newApp(t, path, h, sync)
			if s := h.current(); s.connection != test.connection || !slices.Equal(s.queues, test.queues) {
				t.Errorf("got %s %v, want %s %v", s.connection, s.queues, test.connection, test.queues)
			}
		})
	}
}

func TestASyncConnectionTurnsTheWorkerOff(t *testing.T) {
	path := database(t)
	h := New()
	newApp(t, path, h, map[string]string{"QUEUE_CONNECTION": "sync"})

	if s := h.current(); s.workerOff == "" {
		t.Fatal("the worker would run on a sync connection")
	}
}

func TestTurningTheWorkerOffLeavesTheQueueAlone(t *testing.T) {
	path := database(t)
	h := New(WithoutWorker())
	newApp(t, path, h, nil)

	if len(h.drivers) != 0 {
		t.Fatalf("wrapped %d queue connections with the worker off", len(h.drivers))
	}
}

// TestARedisDispatchWakesTheWorker runs against the Redis server that
// MANTLE_TEST_REDIS_URL names, such as redis://127.0.0.1:6390/0.
func TestARedisDispatchWakesTheWorker(t *testing.T) {
	url := os.Getenv("MANTLE_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set MANTLE_TEST_REDIS_URL to run against Redis")
	}
	path := database(t)
	h := New(WithoutSockets(), WithoutScheduler(), WorkerPoll(time.Minute))
	app := newApp(t, path, h, map[string]string{"QUEUE_CONNECTION": "redis", "REDIS_URL": url})
	if _, err := queue.Clear(app.Context(context.Background()), "redis", "default"); err != nil {
		t.Fatal(err)
	}
	startWorker(t, app, h)
	ch := noted(t)

	for n := range 3 {
		if _, err := queue.Dispatch(app.Context(context.Background()), Noted{Test: t.Name(), N: n}); err != nil {
			t.Fatal(err)
		}
		took := expect(t, ch, n, time.Second)
		t.Logf("job %d started %s after its dispatch", n, took)
	}
}
