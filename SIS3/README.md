# Trail Ration Planner — Checkpoint 3 (Application Integration)

A Go task-processing application that plans calories for hiking trips. Each task is a trip (trail, highest point, days, hikers, kcal per day). Processing produces a ration plan: the daily target is raised by 5% per 1,000 m of elevation (proportionally), then multiplied by days and hikers.

- **Checkpoint 1:** validation, unique IDs, in-memory storage, synchronous processing.
- **Checkpoint 2:** worker pool with a bounded queue.
- **Checkpoint 3 (this):** HTTP API (`net/http`), context cancellation and timeouts, graceful shutdown.

All Checkpoint 1 and 2 behaviour and tests are kept.

## Build and run

Requires Go 1.22+ (uses method patterns in `http.ServeMux`).

```sh
go build -o trailplanner ./cmd/trailplanner
./trailplanner                     # listens on :8080
# or
go run ./cmd/trailplanner -addr :8080 -workers 3 -queue 5 -work-delay 2s -task-timeout 5s -shutdown-timeout 10s
```

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:8080` | listen address |
| `-workers` | `3` | worker goroutines (≥ 2) |
| `-queue` | `5` | queue capacity (≥ 1) |
| `-work-delay` | `2s` | simulated processing time per task (so you can see `queued`/`processing`) |
| `-task-timeout` | `5s` | max processing time per task, `0` = no limit |
| `-shutdown-timeout` | `10s` | max time graceful shutdown may take |

Stop with **Ctrl+C** (SIGINT) or SIGTERM to trigger graceful shutdown.

## HTTP API

### `POST /tasks` — create a task

```sh
curl -i -X POST localhost:8080/tasks \
  -d '{"trail":"Big Almaty Lake","highest_point_meters":2500,"days":1,"hikers":4,"kcal_per_day":2400}'
```

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/TR-000001

{"id":"TR-000001","status":"queued"}
```

Validation: `trail` required, `highest_point_meters` 0–9000, `days` 1–30, `hikers` 1–20, `kcal_per_day` 1000–6000.

### `GET /tasks/{id}` — get state and result

```sh
curl localhost:8080/tasks/TR-000001
```

```json
{"id":"TR-000001","status":"processing"}
```

after processing:

```json
{
  "id": "TR-000001",
  "status": "completed",
  "result": {
    "trail": "Big Almaty Lake",
    "highest_point_meters": 2500,
    "total_calories": 10800,
    "per_hiker": 2700,
    "base_calories_per_day": 2400,
    "adjusted_calories_per_day": 2700,
    "tip": "Pack roughly 10% extra calories for cold weather or a slower pace."
  }
}
```

A task that failed, timed out or was canceled has `"error"` instead of `"result"`:

```json
{"id":"TR-000007","status":"timed_out","error":"context deadline exceeded"}
```

### Status codes

| Code | When | Body |
|---|---|---|
| 202 Accepted | task created and queued | `{"id","status"}` |
| 200 OK | task found | `{"id","status","result"?,"error"?}` |
| 400 Bad Request | malformed JSON, empty body, wrong field type, unknown field, more than one JSON object, invalid values | `{"error":"..."}` |
| 404 Not Found | no task with that id | `{"error":"task \"TR-000099\" not found"}` |
| 405 Method Not Allowed | wrong method (e.g. `DELETE /tasks/1`) | — |
| 413 Payload Too Large | body > 1 MiB | `{"error":"request body is too large"}` |
| 503 Service Unavailable | queue full (with `Retry-After: 1`) or server shutting down | `{"error":"..."}` |

## How the HTTP API uses the worker pool

```text
 POST /tasks ──decode+validate──> Service.Create ──> repo: pending
                                        │
                                        v
                              WorkerPool.Submit(id)  (non-blocking)
                        ┌───────────────┼──────────────────┐
                    accepted        queue full        pool closed
                  pending→queued   rollback+Discard  Discard
                     202             503               503
                        │
        chan TaskID (bounded) ──> worker goroutines ──> Planner.Plan(ctx)
                                                         │
                         repo: processing → completed / failed / timed_out / canceled
 GET /tasks/{id} ──> Service.Get ──> copy of task (RWMutex read lock)
```

- The handler only **creates and submits**; it never calls the planner. It returns 202 as soon as the task ID is in the queue.
- If `Submit` fails (queue full / shutting down) the just-created task is removed with `Service.Discard`, so the API never leaves orphan `pending` tasks. `Discard` only deletes tasks that are still `pending`, under the repository lock.
- `GET` reads a copy of the task from the repository, so it is safe while workers update it.
- Concurrency safety comes from Checkpoint 2: `MemoryRepository` uses a `sync.RWMutex`, state changes use atomic `Modify`, and the pool's `mu` guards sending to the queue vs. closing it.

## Task lifecycle

```text
pending ──Submit──> queued ──worker──> processing ──> completed
   ^                  │                     ├──────> failed      (planner error)
   └── queue full ────┘                     ├──────> timed_out   (task deadline)
                                            └──────> canceled    (context canceled)
```

## Cancellation and timeouts

- **Planner takes a context:** `Planner.Plan(ctx, trip)`. `RationPlanner` waits for its simulated work with `select` on a timer and `ctx.Done()`, so it stops immediately when the context ends.
- **Per-task timeout:** every worker wraps each task in `context.WithTimeout(poolCtx, TaskTimeout)` and always calls `cancel()` (no timer leak). If the deadline passes, the task becomes `timed_out`.
- **Cancellation:** the pool has its own base context (`poolCtx`). It is canceled when the shutdown deadline expires, which aborts running tasks and makes still-queued tasks skip planning; they become `canceled`. `Service.ProcessContext(ctx, id)` also supports cancellation for synchronous processing.
- **No false success:** after planning, `Service.run` checks `ctx.Err()`. If the context ended, the task is marked `timed_out`/`canceled` even if the planner returned a value — so a late result is never stored as `completed`.
- **The HTTP request context is not used for processing.** Task contexts come from the pool, not from `r.Context()`, so a client that disconnects after getting `202` does not cancel its task (there is a test for this).
- The HTTP server also has `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout` and `IdleTimeout` set.

## Graceful shutdown

`main` uses `signal.NotifyContext` for SIGINT/SIGTERM. When the signal arrives, `App.Serve` calls `App.Shutdown`, which uses **one** `context.WithTimeout(ShutdownTimeout)` for all steps:

1. `Pool.StopAccepting()` — sets `closed` and closes the queue under `mu` (once, via `sync.Once`). New `POST /tasks` get **503**.
2. `http.Server.Shutdown(ctx)` — stops listening, waits for in-flight requests to finish.
3. `Pool.Wait(ctx)` — workers drain the remaining queue, finish accepted tasks and exit; `Wait` returns when the `done` channel (closed after `WaitGroup.Wait()`) is closed.

If the deadline expires in step 3, `Wait` cancels the pool context (running and queued tasks become `canceled`), and returns an error wrapping `ErrShutdownTimeout`; the program logs it and exits with code 1. Workers still exit quickly because every task's context is now done.

No panics are possible: sends and the channel close are serialized by `mu`, and the close happens once.

Example log:

```text
listening on 127.0.0.1:8080 (workers=3, queue=5, task timeout=5s)
^C
shutdown: stopped accepting tasks
shutdown: http server stopped
shutdown: all workers finished
bye
```

## Tests

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
go test -v -run HTTP ./...     # only HTTP tests
```

| File | Covers |
|---|---|
| `task_test.go` | Checkpoint 1: validation, IDs, processing, errors |
| `pool_test.go` | Checkpoint 2: worker pool, overlap, full queue, shutdown races |
| `http_test.go` | create (202), bad input & malformed JSON (400/413), get (200), missing (404), 405, async processing through the pool, request cancel does not cancel task, 60 concurrent clients on a real `httptest.Server`, full queue (503 + no orphan), rejection after shutdown |
| `context_test.go` | task timeout (`timed_out`, also for a planner that ignores ctx), cancellation (`canceled`), shutdown deadline cancels unfinished tasks, full app graceful shutdown (tasks finish, POST → 503, workers exit, server closed), app shutdown timeout |

Tests synchronize with channels (`gatePlanner` blocks the planner until the test opens it), `WaitGroup`, `Pool.Closing()` and `Pool.Done()`. `time.After` is used only as a guard against a hanging test, never to wait for work.

## Files

| File | Purpose |
|---|---|
| `task.go` | `Trip`, `Task`, states, transitions, errors |
| `service.go` | `Planner`, `RationPlanner`, repository, `Service` |
| `pool.go` | `WorkerPool`: queue, workers, per-task contexts, shutdown |
| `http.go` | `API`: handlers, JSON decoding, error mapping |
| `app.go` | `App`: wires everything, `Serve` and `Shutdown` |
| `cmd/trailplanner/main.go` | flags, signal handling, starts the app |
