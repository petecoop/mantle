package hearth

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/web"
)

// Run builds the application from options and runs the command that the
// process's arguments name, as laravel.Run does, and exits with its status.
// When the process serves, it also runs the queue worker and the scheduler
// beside the server, as the application's Hearth package says.
//
// When options has no Hearth package, Run installs one with every part on.
func Run(options laravel.Options) {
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

// installed returns the Hearth among packages, or nil.
func installed(packages []laravel.Package) *Hearth {
	for _, pkg := range packages {
		if h, ok := pkg.(*Hearth); ok && h != nil {
			return h
		}
	}

	return nil
}

// run runs the command that args name. When it's serve, the worker and the
// scheduler run beside the server, and every part stops when the process is
// told to: the server finishes its requests, the scheduler its tasks, and the
// worker its jobs, each within the shutdown timeout.
func (h *Hearth) run(app *laravel.App, args []string) error {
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
	// hearth.
	context.AfterFunc(ctx, stop)

	c := console.New(nil, os.Stdout, os.Stderr)
	c.Info("Hearth is running " + describe(s) + " in this process.")
	if s.worker && s.workerOff != "" {
		c.Info("Hearth's queue worker is off: " + s.workerOff + ".")
	}

	var parts sync.WaitGroup
	if worker {
		parts.Go(func() {
			if err := h.work(app.Context(ctx), c); err != nil {
				h.print(func() { c.Errorf("hearth: the queue worker stopped: %v", err) })
			}
		})
	}
	if s.scheduler {
		parts.Go(func() {
			h.scheduler.Store(true)
			defer h.scheduler.Store(false)
			if err := app.Call(ctx, c, "schedule:work"); err != nil {
				h.print(func() { c.Errorf("hearth: the scheduler stopped: %v", err) })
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
