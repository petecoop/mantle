# hearth

Run a whole Laravel for Go app in one process: the web server, Laravel Echo's WebSockets, a queue worker and the scheduler, from one binary. It's meant for small deployments, such as an app on a home server, where a separate Reverb server, a `queue:work` process, a cron entry and Redis are more moving parts than the app needs.

```
./app            # the server, WebSockets, a queue worker and the scheduler
./app migrate    # every other command runs exactly as before
```

## Install

```
go get github.com/petecoop/hearth@latest
```

Add the package in `bootstrap/app.go`:

```go
Packages: []laravel.Package{hearth.New()},
```

Then start the app with `hearth.Run` instead of `laravel.Run` in `main.go`:

```go
func main() {
	hearth.Run(bootstrap.Options())
}
```

For the WebSockets, keep the stock reverb broadcast connection and point it at the app itself:

```dotenv
BROADCAST_CONNECTION=reverb
BROADCAST_QUEUE_CONNECTION=sync
REVERB_APP_ID=my-app
REVERB_APP_KEY=...
REVERB_APP_SECRET=...
REVERB_HOST=localhost
REVERB_PORT=8000        # the app's own port
```

Since the server runs the worker, `laravel dev` (the `dev` script in `package.json`) no longer needs its separate queue process.

## Turning parts on and off

Every part is on by default. Turn one off in code:

```go
hearth.New(
	hearth.WithoutScheduler(),               // cron runs schedule:run instead
	hearth.WorkerQueues("database", "high", "default"),
	hearth.WorkerConcurrency(4),
)
```

Or at deploy time. The environment wins over the code:

| Variable | Default | |
|---|---|---|
| `HEARTH_SOCKETS` | `true` | Serve Echo's WebSockets. Off, or with a non-reverb broadcast connection, nothing is served. |
| `HEARTH_WORKER` | `true` | Run a queue worker in the server. |
| `HEARTH_SCHEDULER` | `true` | Run the scheduler (`schedule:work`) in the server. |
| `HEARTH_WORKER_CONNECTION` | `QUEUE_CONNECTION` | The queue connection the worker works. |
| `HEARTH_WORKER_QUEUES` | the connection's queue | Queues in priority order, such as `high,default`. |
| `HEARTH_WORKER_CONCURRENCY` | `1` | How many jobs run at once. |
| `HEARTH_WORKER_POLL` | `3s` | How often an idle worker looks for jobs that *other* processes dispatched. |

Each part's own command still works, so you can split one out later: set `HEARTH_WORKER=false` and run `./app queue:work` as its own service, and so on. A `sync` or `discard` queue connection turns the worker off by itself.

## How it works

**WebSockets.** A from-scratch Pusher-protocol server (the protocol Echo and pusher-js speak) on the app's own routes, at the paths Reverb uses: `/app/{key}` for browsers and `/apps/{id}/...` for the HTTP API. Private and presence channels are signed by the framework's reverb connection and checked with the same secret. Broadcasts made in the server process, by requests, in-process jobs or scheduled tasks, go to the browsers in memory. Other processes, such as `./app some:command`, publish over the HTTP API as they would to Reverb.

**The queue worker** runs jobs through the framework's own `queue.Worker`, exactly as `queue:work` does: the same retries, backoff, failed jobs, batches, chains and workflows. It differs in how it finds jobs:

- `queue:work` asks the queue for a job and, when there's none, sleeps for `--sleep` (3 seconds) before asking again. So a job waits up to 3 seconds. That's true on Redis too, unless the connection sets `BlockFor`.
- Hearth wraps the `database` and `redis` connections around the framework's own drivers, so jobs are stored exactly as before. When this process pushes a job, the wrapper wakes the worker at once, and when the job has a delay, it wakes the worker when the job is due. Dispatch to start takes about 1 ms on SQLite and 0.3 ms on Redis.
- Jobs dispatched by other processes (a console command, say) are found when the worker polls, every `HEARTH_WORKER_POLL`. On a redis connection with `BlockFor` set, they're found at once too, because the worker waits on Redis's own blocking pop.

**The scheduler** is the framework's `schedule:work`: it runs due tasks at the top of every minute, as cron would.

**Shutdown.** On SIGINT or SIGTERM, the server finishes its requests, the scheduler its tasks and the worker its jobs, each within `SERVER_SHUTDOWN_TIMEOUT`. A job still running then is picked up again after the next start, once its reservation lapses. A second signal ends the process at once.

## Why not just run `queue:work` in a goroutine

That works, and hearth's first prototype did it, but:

- **Ticks would run twice.** `serve` and `queue:work` each start every tick, and in one process that means two runs per interval.
- **Restarting the worker could break the server.** The app tracks background work (`r.Background`, ticks) in one place. When `queue:work` stops, for example after `queue:restart`, it waits for *all* of the app's background work, and if that takes longer than the shutdown timeout, it cancels it for the rest of the process's life.
- **Jobs would still wait up to 3 seconds.** `queue:work` sleeps between polls, and nothing in the process can wake it.

Hearth's worker starts no ticks, has nothing to restart, and is woken by the queue.

## Limits

- **Run one server process.** The WebSocket connections and the worker's wake-ups live in this process's memory. Two copies would each hold their own browsers, and each would run the scheduler (use `OnOneRunner()` on tasks if that could happen, such as while two deploys overlap).
- **`queue:restart` and `queue:pause` don't reach hearth's worker.** Restart the process to load new code.
- **Retries wait for the poll.** A job released with a backoff is found at the next poll after it's due, not the moment it's due.
- **Direct publishing uses the broadcaster's fake slot.** Laravel for Go has no hook for a custom broadcast connection, so the server installs the hub with `broadcast.From(ctx).Fake(...)`. The hub still routes each message by its connection, so `BroadcastVia("log")` and similar behave. A test that serves the WebSockets for real and then calls `broadcasttest.New` would find the slot taken: pass `hearth.WithoutDirectPublishing()`.
- **SQLite has one writer.** Requests, the worker and the scheduler share it. Fine at this scale; move to Postgres when it isn't.
- **Inertia SSR** is a Node server, so it can't run here. Without it, pages render in the browser.

## Stats

`hearth.From(ctx).Stats()` reports the open WebSocket connections and channels, whether the worker and scheduler are running, and how many jobs the worker has processed and failed. That's handy for a status page or health check.
