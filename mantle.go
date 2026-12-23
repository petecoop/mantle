// Package mantle runs a whole Laravel for Go application in one process: the
// web server, Laravel Echo's WebSockets, a queue worker and the scheduler. It's
// meant for small deployments, such as an app on a home server, that would
// rather run one binary than a web server, a Reverb server, a queue worker and
// a cron entry.
//
// Install it in two places. Add it to the application's packages, which serves
// the WebSockets and lets the queue wake its worker:
//
//	Packages: []laravel.Package{mantle.New()},
//
// and start the application with mantle.Run instead of laravel.Run in main.go:
//
//	func main() {
//		mantle.Run(bootstrap.Options())
//	}
//
// When the binary serves (it's run with no command, or with serve), Run starts
// the worker and the scheduler beside the server. Every other command, such as
// migrate or queue:work, runs exactly as laravel.Run would run it, so the
// parts can still be split into their own processes later.
//
// Each part can be turned off with an option to [New], or at deploy time with
// an environment variable, which wins over the option:
//
//	MANTLE_SOCKETS=false             serve no WebSockets (use a real Reverb server)
//	MANTLE_WORKER=false              run no queue worker in the server
//	MANTLE_SCHEDULER=false           run no scheduler in the server
//	MANTLE_WORKER_CONNECTION=redis   the queue connection the worker works
//	MANTLE_WORKER_QUEUES=high,default
//	MANTLE_WORKER_CONCURRENCY=4      how many jobs run at once
//	MANTLE_WORKER_POLL=3s            how often the worker looks for jobs that
//	                                 other processes dispatched
//
// A job dispatched in the serving process wakes the worker straight away, on
// the database and redis connections alike, so it starts in milliseconds
// rather than at the worker's next poll.
package mantle

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// Mantle runs an application's parts in one process. Install it with
// laravel.Options.Packages and start the application with [Run].
type Mantle struct {
	// options are the settings that New's options chose, before the
	// environment's overrides.
	options settings

	mu sync.Mutex
	// settings are options with the environment's overrides, which Register
	// works out.
	settings settings
	// drivers are the queue connections that wake the worker, one per
	// connection, kept across Register calls.
	drivers map[string]*wakingDriver

	sockets *sockets

	worker    atomic.Bool
	scheduler atomic.Bool
	processed atomic.Int64
	failed    atomic.Int64
	printing  sync.Mutex
}

// settings says which parts run and how.
type settings struct {
	sockets bool
	// direct makes the server's own broadcasts go straight to its browsers.
	direct    bool
	worker    bool
	scheduler bool

	// connection and queues are what the worker works; empty means the
	// default connection and its queue.
	connection  string
	queues      []string
	concurrency int
	poll        time.Duration

	// workerOff says why the worker can't run even though it's on, such as
	// a sync queue connection.
	workerOff string
}

// Option changes how [New] sets up the application's parts.
type Option func(*settings)

// WithoutSockets serves no WebSockets, for an application that broadcasts
// through a Reverb server of its own. MANTLE_SOCKETS overrides it.
func WithoutSockets() Option {
	return func(s *settings) { s.sockets = false }
}

// WithoutDirectPublishing sends the server's own broadcasts to its WebSockets
// over HTTP, as every other process does, rather than in memory. Direct
// publishing takes the broadcaster's fake slot, so a test that serves the
// WebSockets for real and then calls broadcasttest.New needs this.
func WithoutDirectPublishing() Option {
	return func(s *settings) { s.direct = false }
}

// WithoutWorker runs no queue worker in the server, for when one runs in a
// process of its own. MANTLE_WORKER overrides it.
func WithoutWorker() Option {
	return func(s *settings) { s.worker = false }
}

// WithoutScheduler runs no scheduler in the server, for when cron or
// schedule:work runs it. MANTLE_SCHEDULER overrides it.
func WithoutScheduler() Option {
	return func(s *settings) { s.scheduler = false }
}

// WorkerConnection makes the worker work the named queue connection, rather
// than the default one. MANTLE_WORKER_CONNECTION overrides it.
func WorkerConnection(name string) Option {
	return func(s *settings) { s.connection = name }
}

// WorkerQueues makes the worker work these queues of its connection, in
// priority order, rather than the connection's own queue.
// MANTLE_WORKER_QUEUES overrides it.
func WorkerQueues(queues ...string) Option {
	return func(s *settings) { s.queues = queues }
}

// WorkerConcurrency sets how many jobs the worker runs at once, 1 by default.
// MANTLE_WORKER_CONCURRENCY overrides it.
func WorkerConcurrency(jobs int) Option {
	return func(s *settings) { s.concurrency = jobs }
}

// WorkerPoll sets how often an idle worker looks for jobs it wasn't woken for:
// ones another process dispatched, such as a console command. It's 3 seconds
// by default. MANTLE_WORKER_POLL overrides it.
func WorkerPoll(every time.Duration) Option {
	return func(s *settings) { s.poll = every }
}

// New returns the package to install in the application, with every part on.
func New(options ...Option) *Mantle {
	s := settings{sockets: true, direct: true, worker: true, scheduler: true, concurrency: 1, poll: 3 * time.Second}
	for _, option := range options {
		option(&s)
	}

	return &Mantle{options: s, settings: s, drivers: map[string]*wakingDriver{}, sockets: newSockets()}
}

// From returns the Mantle installed on ctx's application.
func From(ctx context.Context) *Mantle {
	return laravel.ServicesOf[*Mantle](ctx)
}

// Register serves the WebSockets and makes the database and redis queue
// connections wake the worker. Laravel may call it more than once, and each
// call registers the same things.
func (h *Mantle) Register(app *laravel.Registrar) error {
	cfg, env := app.Config(), app.Env()

	s := h.options
	s.sockets = env.Bool("MANTLE_SOCKETS", s.sockets)
	s.worker = env.Bool("MANTLE_WORKER", s.worker)
	s.scheduler = env.Bool("MANTLE_SCHEDULER", s.scheduler)
	s.connection = env.String("MANTLE_WORKER_CONNECTION", s.connection)
	if queues := env.List("MANTLE_WORKER_QUEUES"); len(queues) > 0 {
		s.queues = queues
	}
	s.concurrency = env.Int("MANTLE_WORKER_CONCURRENCY", s.concurrency)
	s.poll = env.Value("MANTLE_WORKER_POLL", s.poll, time.ParseDuration)
	if s.concurrency < 1 || s.concurrency > 65535 {
		return fmt.Errorf("mantle: the worker's concurrency is %d, but it must be from 1 to 65535", s.concurrency)
	}
	if s.poll <= 0 {
		return fmt.Errorf("mantle: the worker's poll interval is %s, but it must be more than zero", s.poll)
	}

	if s.connection == "" {
		s.connection = cfg.Queue.Default
	}
	conn, ok := cfg.Queue.Connections[s.connection]
	switch {
	case !s.worker:
	case !ok:
		return fmt.Errorf("mantle: the worker's queue connection %q isn't in config.Queue.Connections", s.connection)
	case conn.Driver == "sync":
		s.workerOff = fmt.Sprintf("the %s queue connection runs each job as it's dispatched", s.connection)
	case conn.Driver == "discard":
		s.workerOff = fmt.Sprintf("the %s queue connection discards its jobs", s.connection)
	}
	if len(s.queues) == 0 {
		s.queues = []string{cmp.Or(conn.Queue, "default")}
	}

	app.Commands(&keyCommand{})

	h.sockets.direct = s.direct
	if s.sockets && h.sockets.configure(cfg) {
		app.Bare(h.sockets.routes)
	} else {
		s.sockets = false
	}

	if s.worker {
		for _, name := range slices.Sorted(maps.Keys(cfg.Queue.Connections)) {
			if driver := h.driver(cfg, name); driver != nil {
				app.QueueConnection(name, queue.Connection{Driver: driver, Queue: cfg.Queue.Connections[name].Queue})
			}
		}
	}

	h.mu.Lock()
	h.settings = s
	h.mu.Unlock()
	app.Services(h)

	return nil
}

// current returns the settings that Register worked out.
func (h *Mantle) current() settings {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.settings
}

// Stats describes what the application's parts are doing right now.
type Stats struct {
	// Sockets reports whether the application serves WebSockets, and
	// Connections and Channels how many browsers and occupied channels it holds.
	Sockets     bool
	Connections int
	Channels    int
	// DirectPublishing reports whether this process's broadcasts reach the
	// browsers in memory, rather than over HTTP.
	DirectPublishing bool

	// Worker and Scheduler report whether they're running in this process.
	Worker    bool
	Scheduler bool
	// WorkerConnection, WorkerQueues and WorkerConcurrency are what the
	// worker works, and how many of its jobs run at once.
	WorkerConnection  string
	WorkerQueues      []string
	WorkerConcurrency int
	// Processed and Failed count the jobs the worker has run, and how many of
	// them failed for good.
	Processed int64
	Failed    int64
}

// Stats returns what the application's parts are doing right now.
func (h *Mantle) Stats() Stats {
	connections, channels := h.sockets.counts()
	s := h.current()

	return Stats{
		Sockets:           s.sockets,
		Connections:       connections,
		Channels:          channels,
		DirectPublishing:  h.sockets.attached.Load(),
		Worker:            h.worker.Load(),
		Scheduler:         h.scheduler.Load(),
		WorkerConnection:  s.connection,
		WorkerQueues:      slices.Clone(s.queues),
		WorkerConcurrency: s.concurrency,
		Processed:         h.processed.Load(),
		Failed:            h.failed.Load(),
	}
}
