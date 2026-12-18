package mantle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/queue/redisqueue"
	"go.laravel.com/redis"
)

// wakeSlack is how long after a delayed job is due the worker looks for it,
// so the job's row or key is due by the time the worker asks.
const wakeSlack = 20 * time.Millisecond

// A waker wakes an idle worker. Waking it while it's busy leaves one wake
// pending, so the worker looks again as soon as it's free.
type waker struct{ ch chan struct{} }

func newWaker() *waker {
	return &waker{ch: make(chan struct{}, 1)}
}

func (w *waker) wake() {
	select {
	case w.ch <- struct{}{}:
	default:
	}
}

// wakeAfter wakes the worker once a job delayed by d is due.
func (w *waker) wakeAfter(d time.Duration) {
	if d <= 0 {
		w.wake()
		return
	}
	time.AfterFunc(d+wakeSlack, w.wake)
}

// wakingDriver is a database or redis queue driver that wakes the process's
// worker whenever this process pushes a job, so the job doesn't wait for the
// worker's next poll. It stores jobs exactly as the framework's own driver
// does, because it is the framework's own driver: it makes it the first time
// it's used.
//
// Pushes from other processes don't wake the worker; it finds those when it
// polls, or at once on a redis connection with BlockFor set.
type wakingDriver struct {
	*waker
	connection string
	// blocks reports whether Reserve waits for jobs itself, as the redis
	// driver does with BlockFor, so the worker needn't wait between looks.
	blocks bool
	make   func(ctx context.Context) queue.Driver

	mu    sync.Mutex
	inner queue.Driver
}

// driver returns the queue connection's waking driver, made once, or nil when
// the connection isn't a database or redis one mantle can wake.
func (h *Mantle) driver(cfg *config.Config, name string) *wakingDriver {
	h.mu.Lock()
	defer h.mu.Unlock()
	if d, ok := h.drivers[name]; ok {
		return d
	}

	c := cfg.Queue.Connections[name]
	d := &wakingDriver{waker: newWaker(), connection: name}
	switch c.Driver {
	case "database":
		d.make = func(ctx context.Context) queue.Driver {
			ctx = db.Outside(ctx)
			if c.Connection != "" {
				ctx = db.Connection(ctx, c.Connection)
			}

			return queue.NewDatabaseDriver(db.From(ctx), cmp.Or(c.Table, "jobs"))
		}
	case "redis":
		// Without the Redis connection, Laravel's own connection reports
		// why it can't take jobs, so leave it be.
		if _, ok := cfg.Redis.Connections[c.Connection]; !ok {
			return nil
		}
		d.blocks = c.BlockFor > 0
		d.make = func(ctx context.Context) queue.Driver {
			return redisqueue.New(redis.Connection(ctx, c.Connection), c.BlockFor)
		}
	default:
		return nil
	}
	h.drivers[name] = d

	return d
}

// wakerFor returns the waker of the named connection, or nil when it doesn't
// have one.
func (h *Mantle) wakerFor(name string) *wakingDriver {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.drivers[name]
}

// bind makes each waking driver's own driver with ctx, which should be the
// application's plain context, so that no transaction or other database
// connection that a later caller's context carries can be mistaken for the
// queue's. Run binds them as the application starts. A driver that can't be
// made yet, such as on an application without a database, is made on first
// use instead.
func (h *Mantle) bind(ctx context.Context) {
	h.mu.Lock()
	drivers := make([]*wakingDriver, 0, len(h.drivers))
	for _, d := range h.drivers {
		drivers = append(drivers, d)
	}
	h.mu.Unlock()

	for _, d := range drivers {
		_, _ = d.driver(ctx)
	}
}

// driver returns the framework's driver, making it with ctx the first time.
func (d *wakingDriver) driver(ctx context.Context) (inner queue.Driver, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inner != nil {
		return d.inner, nil
	}

	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("mantle: the %s queue connection can't be used: %v", d.connection, recovered)
		}
	}()
	d.inner = d.make(ctx)

	return d.inner, nil
}

func (d *wakingDriver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	inner, err := d.driver(ctx)
	if err != nil {
		return err
	}
	if err := inner.Push(ctx, name, payload, delay); err != nil {
		return err
	}
	d.wakeAfter(delay)

	return nil
}

func (d *wakingDriver) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	inner, err := d.driver(ctx)
	if err != nil {
		return err
	}
	if bulk, ok := inner.(queue.BulkPusher); ok {
		err = bulk.PushBulk(ctx, name, payloads)
	} else {
		for _, payload := range payloads {
			if err = inner.Push(ctx, name, payload, 0); err != nil {
				break
			}
		}
	}
	// Some of the jobs may be stored even when the push failed partway.
	d.wake()

	return err
}

func (d *wakingDriver) Reserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	inner, err := d.driver(ctx)
	if err != nil {
		return nil, err
	}

	return inner.Reserve(ctx, queues)
}

func (d *wakingDriver) Clear(ctx context.Context, name string) (int64, error) {
	inner, err := d.driver(ctx)
	if err != nil {
		return 0, err
	}

	return inner.Clear(ctx, name)
}

func (d *wakingDriver) Sizes(ctx context.Context, name string) (queue.Sizes, error) {
	inner, err := d.driver(ctx)
	if err != nil {
		return queue.Sizes{}, err
	}
	sizer, ok := inner.(queue.Sizer)
	if !ok {
		return queue.Sizes{}, errors.New("mantle: the queue driver doesn't report its sizes")
	}

	return sizer.Sizes(ctx, name)
}
