package trailplanner

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// ignoringPlanner ignores cancellation in its result: it waits for ctx to
// end and then still returns a successful plan. The service must not store
// that late result as completed.
type ignoringPlanner struct{}

func (ignoringPlanner) Plan(ctx context.Context, trip Trip) (RationPlan, error) {
	<-ctx.Done()
	return RationPlanner{}.Plan(context.Background(), trip)
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second): // guard against a hanging test only
		t.Fatalf("timed out waiting for %s", what)
	}
}

func newTimeoutPool(t *testing.T, planner Planner, timeout time.Duration) (*Service, *WorkerPool) {
	t.Helper()
	s := NewService(NewMemoryRepository(), planner)
	p, err := NewPool(s, PoolConfig{Workers: 2, QueueCapacity: 5, TaskTimeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Shutdown)
	return s, p
}

// 10: a task that runs longer than TaskTimeout ends as timed_out.
func TestTaskTimeout(t *testing.T) {
	cases := []struct {
		name    string
		planner Planner
	}{
		{"slow planner stops on deadline", RationPlanner{Delay: time.Hour}},
		{"planner ignoring ctx is not marked completed", ignoringPlanner{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, p := newTimeoutPool(t, tc.planner, 20*time.Millisecond)
			task, err := p.CreateAndSubmit(trip("Slow", 1))
			if err != nil {
				t.Fatal(err)
			}
			p.Shutdown() // returns once the worker has given up on the task

			got := mustState(t, s, task.ID, StateTimedOut)
			if got.Result != nil {
				t.Fatalf("timed out task has a result: %+v", got.Result)
			}
			if !strings.Contains(got.Error, "deadline exceeded") {
				t.Fatalf("error = %q", got.Error)
			}
		})
	}
}

func TestFastTaskFinishesWithinTimeout(t *testing.T) {
	s, p := newTimeoutPool(t, RationPlanner{}, time.Second)
	task, err := p.CreateAndSubmit(trip("Quick", 2))
	if err != nil {
		t.Fatal(err)
	}
	p.Shutdown()
	if got := mustState(t, s, task.ID, StateCompleted); got.Result.TotalCalories != expectedTotal(2) {
		t.Fatalf("wrong result %+v", got.Result)
	}
}

func TestNewPoolRejectsNegativeTimeout(t *testing.T) {
	if _, err := NewPool(testService(), PoolConfig{Workers: 2, QueueCapacity: 1, TaskTimeout: -time.Second}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected config error, got %v", err)
	}
}

// 9: canceling the context stops processing and the task becomes canceled.
func TestProcessContextCancellation(t *testing.T) {
	t.Run("canceled while planning", func(t *testing.T) {
		gate := newGatePlanner()
		t.Cleanup(gate.open)
		s := NewService(NewMemoryRepository(), gate)
		task, err := s.Create(trip("Ridge", 1))
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		type result struct {
			task Task
			err  error
		}
		done := make(chan result, 1)
		go func() {
			got, err := s.ProcessContext(ctx, task.ID)
			done <- result{got, err}
		}()

		gate.waitStarted(t, 1)
		mustState(t, s, task.ID, StateProcessing)
		cancel()

		var r result
		select {
		case r = <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("ProcessContext did not return after cancel")
		}
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", r.err)
		}
		if r.task.State != StateCanceled || r.task.Result != nil {
			t.Fatalf("returned task %+v", r.task)
		}
		mustState(t, s, task.ID, StateCanceled)
	})

	t.Run("already canceled context skips planning", func(t *testing.T) {
		gate := newGatePlanner()
		s := NewService(NewMemoryRepository(), gate)
		task, err := s.Create(trip("Ridge", 1))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := s.ProcessContext(ctx, task.ID); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
		mustState(t, s, task.ID, StateCanceled)
		if n := len(gate.started); n != 0 {
			t.Fatalf("planner ran %d times for a canceled context", n)
		}
		if _, err := s.Process(task.ID); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("canceled task was processed again: %v", err)
		}
	})
}

// 9, 11: if the shutdown deadline expires, unfinished tasks (running and
// still queued) are canceled, workers still exit, nothing is completed.
func TestPoolShutdownDeadlineCancelsUnfinishedTasks(t *testing.T) {
	gate := newGatePlanner() // never opened: tasks would block forever
	s, p := newPool(t, gate, 2, 5)

	var ids []TaskID
	for i := 0; i < 4; i++ {
		task, err := p.CreateAndSubmit(trip("Stuck", 1))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	gate.waitStarted(t, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := p.ShutdownContext(ctx)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want shutdown timeout", err)
	}

	waitClosed(t, p.Done(), "workers to exit")
	for _, id := range ids {
		mustState(t, s, id, StateCanceled)
	}
	if _, err := p.CreateAndSubmit(trip("Late", 1)); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("submit after shutdown: %v", err)
	}
}

func startApp(t *testing.T, cfg Config) (*App, string, context.CancelFunc, <-chan error) {
	t.Helper()
	app, err := NewApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- app.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		waitClosed(t, app.Pool.Done(), "workers to exit")
	})
	return app, "http://" + ln.Addr().String(), cancel, serveErr
}

func postTrip(t *testing.T, url string) TaskID {
	t.Helper()
	resp, err := http.Post(url+"/tasks", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status %d", resp.StatusCode)
	}
	var tr taskResponse
	if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
		t.Fatal(err)
	}
	return tr.ID
}

// 11, 12: graceful shutdown of the whole application. Accepted tasks finish,
// new submissions are rejected, the server stops, workers exit.
func TestAppGracefulShutdown(t *testing.T) {
	gate := newGatePlanner()
	t.Cleanup(gate.open)
	app, url, stop, serveErr := startApp(t, Config{Workers: 2, QueueCapacity: 5, ShutdownTimeout: 5 * time.Second, Planner: gate})

	ids := []TaskID{postTrip(t, url), postTrip(t, url), postTrip(t, url)}
	gate.waitStarted(t, 2) // two running, one queued

	stop() // like SIGINT
	waitClosed(t, app.Pool.Closing(), "pool to stop accepting")

	rec := do(t, app.Handler(), http.MethodPost, "/tasks", validBody)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST during shutdown: status %d, want 503", rec.Code)
	}

	select {
	case err := <-serveErr:
		t.Fatalf("Serve returned %v before accepted tasks finished", err)
	default:
	}

	gate.open()
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("graceful shutdown returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return")
	}
	waitClosed(t, app.Pool.Done(), "workers to exit")
	for _, id := range ids {
		mustState(t, app.Service, id, StateCompleted)
	}
	if _, err := http.Get(url + "/tasks/" + string(ids[0])); err == nil {
		t.Fatal("server still accepts connections after shutdown")
	}
}

// 10, 11: shutdown that cannot finish in time reports the timeout.
func TestAppShutdownTimeout(t *testing.T) {
	gate := newGatePlanner() // never opened
	app, url, stop, serveErr := startApp(t, Config{Workers: 2, QueueCapacity: 5, ShutdownTimeout: 50 * time.Millisecond, Planner: gate})

	id := postTrip(t, url)
	gate.waitStarted(t, 1)
	stop()

	select {
	case err := <-serveErr:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("err = %v, want ErrShutdownTimeout", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after the shutdown deadline")
	}
	waitClosed(t, app.Pool.Done(), "workers to exit")
	mustState(t, app.Service, id, StateCanceled)
}

func TestNewAppValidatesConfig(t *testing.T) {
	if _, err := NewApp(Config{Workers: 2, QueueCapacity: 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing shutdown timeout: %v", err)
	}
	if _, err := NewApp(Config{Workers: 1, QueueCapacity: 1, ShutdownTimeout: time.Second}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("one worker: %v", err)
	}
}
