# mantle

Run a Laravel for Go app as one process, including the web server, Websockets, Queue workers and the Scheduler.

For small simple single-server deployments you can enjoy all the components of Laravel without managing several processes.

## What

| Part | Replaces | What runs | What changes |
|---|---|---|---|
| [WebSockets](#websockets) | `reverb:start` | Mantle's own Pusher-protocol server | Shares the app's port; supports fewer features than Reverb |
| [Queue worker](#queue-worker) | `queue:work` | Mantle's loop around Laravel's worker | Jobs queued by the server start at once, not at the next poll; ignores `queue:restart` and `queue:pause` |
| [Scheduler](#scheduler) | cron or `schedule:work` | Laravel's `schedule:work` | Runs inside the server |

Your jobs, events, schedule and Echo code stay the same. You can turn off any
part and run Laravel's own command for it instead.

## Install

```
go get github.com/petecoop/mantle@latest
```

Add the package in `bootstrap/app.go`:

```go
Packages: []laravel.Package{mantle.New()},
```

Then start the app with `mantle.Run` instead of `laravel.Run` in `main.go`:

```go
func main() {
	mantle.Run(bootstrap.Options())
}
```

## Usage

Every part is on by default. Configure them with options to `mantle.New` in `bootstrap/app.go`, or with environment variables at deploy time. The environment wins over the code.

```go
Packages: []laravel.Package{
	mantle.New(
		mantle.WorkerConcurrency(4),
		mantle.WithoutScheduler(),
	),
},
```

### WebSockets

Mantle uses Laravel's own `reverb` broadcast connection, so it's configured with the same `REVERB_*` env variables:

```dotenv
BROADCAST_CONNECTION=reverb
BROADCAST_QUEUE_CONNECTION=sync
REVERB_APP_ID=my-app
REVERB_APP_KEY=...
REVERB_APP_SECRET=...
REVERB_HOST=localhost
REVERB_PORT=8000
```

You can generate a random app ID, key and secret with:

```
laravel mantle:key
```

With any other broadcast connection, mantle serves no WebSockets.

| Option | Variable | Default | |
|---|---|---|---|
| `WithoutSockets()` | `MANTLE_SOCKETS` | `true` | Serve Echo's WebSockets. |
| `WithoutDirectPublishing()` | | on | Deliver the server's own broadcasts in memory rather than over HTTP. Only tests should need to turn this off: see [Limits](#limits). |

To use a separate Reverb server, set `MANTLE_SOCKETS=false` and set the env variables up for that.

### Queue worker

Jobs dispatched in the same process start almost instantly. As the server and worker share the same process dispatching a job pokes the worker awake so it doesn't need to wait for the usual 3s poll time used by `queue:work`.

The worker works your default queue connection with a concurrency of 1. To change that:

```go
mantle.New(
	mantle.WorkerConnection("redis"),
	mantle.WorkerQueues("high", "default", "large"),
	mantle.WorkerConcurrency(4),
)
```

| Option | Variable | Default | |
|---|---|---|---|
| `WithoutWorker()` | `MANTLE_WORKER` | `true` | Run a queue worker in the server. |
| `WorkerConnection(name)` | `MANTLE_WORKER_CONNECTION` | `QUEUE_CONNECTION` | The queue connection to work. |
| `WorkerQueues(queues...)` | `MANTLE_WORKER_QUEUES` | the connection's queue | Queues in priority order, such as `high,default`. |
| `WorkerConcurrency(jobs)` | `MANTLE_WORKER_CONCURRENCY` | `1` | How many jobs run at once. |
| `WorkerPoll(every)` | `MANTLE_WORKER_POLL` | `3s` | How often an idle worker looks for jobs that *other* processes dispatched. |

A `sync` or `discard` queue connection turns the worker off by itself.

Since the server runs the worker, `laravel dev` (the `dev` script in `package.json`) no longer needs its separate queue process.

To run the worker as its own service, set `MANTLE_WORKER=false` and run `./app queue:work`.

### Scheduler

Your app's schedule runs as it is, with no cron entry.

| Option | Variable | Default | |
|---|---|---|---|
| `WithoutScheduler()` | `MANTLE_SCHEDULER` | `true` | Run the scheduler in the server. |

To run it separately, set `MANTLE_SCHEDULER=false`, then run `./app schedule:work` as its own service or `./app schedule:run` from cron every minute.

### Stats

`mantle.From(ctx).Stats()` reports the open WebSocket connections and channels, whether the worker and scheduler are running, and how many jobs the worker has processed and failed.
