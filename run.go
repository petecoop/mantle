package mantle

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/web"
)

// Run builds the application from options and runs the command that the
// process's arguments name, as laravel.Run does, and exits with its status.
// When the process serves, it also runs the queue worker and the scheduler
// beside the server, as the application's Mantle package says.
//
// When options has no Mantle package, Run installs one with every part on.
func Run(options laravel.Options) {
	if printsKey(os.Args[1:]) {
		exit((&keyCommand{}).Run(context.Background(), console.New(nil, os.Stdout, os.Stderr)))
		return
	}

	h := installed(options.Packages)
	if h == nil {
		h = New()
		options.Packages = append(slices.Clip(options.Packages), h)
	}

	app, err := laravel.New(options)
	if err == nil {
		err = h.run(app, os.Args[1:])
		_ = app.Close()
	}
	exit(err)
}

// installed returns the Mantle among packages, or nil.
func installed(packages []laravel.Package) *Mantle {
	for _, pkg := range packages {
		if h, ok := pkg.(*Mantle); ok && h != nil {
			return h
		}
	}

	return nil
}

// run runs the command that args name. When it's serve, the worker and the
// scheduler run beside the server, and every part stops when the process is
// told to: the server finishes its requests, the scheduler its tasks, and the
// worker its jobs, each within the shutdown timeout.
func (h *Mantle) run(app *laravel.App, args []string) error {
	h.bind(app.Context(context.Background()))
	if !serving(args) {
		return app.Run(context.Background())
	}

	s := h.current()
	if s.sockets {
		// Broadcasts made in this process go straight to the browsers, from
		// the first request on.
		h.sockets.attach(app.Context(context.Background()))
	}
	worker := s.worker && s.workerOff == ""
	if !worker && !s.scheduler {
		return app.Run(context.Background())
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The server listens for the signals too. Once one comes, stop listening,
	// so that a second one ends the process at once, as it does without
	// mantle.
	context.AfterFunc(ctx, stop)

	c := console.New(nil, os.Stdout, os.Stderr)
	c.Info("Mantle is running " + describe(s) + " in this process.")
	if s.worker && s.workerOff != "" {
		c.Info("Mantle's queue worker is off: " + s.workerOff + ".")
	}

	var parts sync.WaitGroup
	if worker {
		parts.Go(func() {
			if err := h.work(app.Context(ctx), c); err != nil {
				h.print(func() { c.Errorf("mantle: the queue worker stopped: %v", err) })
			}
		})
	}
	if s.scheduler {
		parts.Go(func() {
			err := h.schedule(ctx, c, app.Config().Server.ShutdownTimeout, func() error {
				return app.Call(ctx, c, "schedule:work")
			})
			if err != nil {
				h.print(func() { c.Errorf("mantle: the scheduler stopped: %v", err) })
			}
		})
	}

	err := app.Run(ctx)
	// The server can stop by itself, such as when its port is taken: stop
	// the other parts with it.
	stop()
	parts.Wait()

	return err
}

// schedule runs the scheduler, which work does until ctx ends, then waits for
// the tasks in progress up to timeout. schedule:work itself waits for them
// without a limit, so a task that never ended would keep the process alive.
// A task still running then ends with the process, unless it's a command,
// which has a process of its own.
func (h *Mantle) schedule(ctx context.Context, c *console.Console, timeout time.Duration, work func() error) error {
	h.scheduler.Store(true)
	defer h.scheduler.Store(false)

	stopped := make(chan error, 1)
	go func() { stopped <- work() }()

	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
	}
	select {
	case err := <-stopped:
		return err
	case <-time.After(timeout):
		h.print(func() { c.Warnf("mantle: stopped waiting for the scheduled tasks in progress after %s.", timeout) })
		return nil
	}
}

// serving reports whether args run the server: no command, or serve.
func serving(args []string) bool {
	return len(args) == 0 || args[0] == "serve"
}

// describe lists the parts that run beside the server.
func describe(s settings) string {
	parts := []string{"the web server"}
	if s.sockets {
		parts = append(parts, "WebSockets")
	}
	if s.worker && s.workerOff == "" {
		parts = append(parts, "a queue worker ("+s.connection+": "+strings.Join(s.queues, ", ")+")")
	}
	if s.scheduler {
		parts = append(parts, "the scheduler")
	}
	if len(parts) == 1 {
		return parts[0]
	}

	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}

// exit ends the process as laravel.Run does: quietly on success, and
// otherwise with the error's message and exit status.
func exit(err error) {
	if err == nil {
		return
	}

	code := 1
	var exitErr *console.ExitError
	if errors.As(err, &exitErr) {
		code, err = exitErr.Code, exitErr.Err
	}
	if err != nil {
		console.New(nil, os.Stdout, os.Stderr).Error(err.Error())
	}
	var panicked *web.PanicError
	if errors.As(err, &panicked) {
		_, _ = os.Stderr.Write(panicked.Stack)
	}
	os.Exit(code)
}
