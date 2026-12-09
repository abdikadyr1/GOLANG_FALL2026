package trailplanner

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"
)

// Config holds everything needed to run the whole application.
type Config struct {
	Workers         int
	QueueCapacity   int
	TaskTimeout     time.Duration // per-task processing limit (0 = none)
	ShutdownTimeout time.Duration // max time for graceful shutdown
	Planner         Planner       // nil means RationPlanner{}
}

// App wires the service, worker pool and HTTP server together and owns
// their shutdown order.
type App struct {
	Service *Service
	Pool    *WorkerPool
	server  *http.Server

	shutdownTimeout time.Duration
}

func NewApp(cfg Config) (*App, error) {
	if cfg.ShutdownTimeout <= 0 {
		return nil, fmt.Errorf("%w: shutdown timeout must be positive", ErrInvalidConfig)
	}
	planner := cfg.Planner
	if planner == nil {
		planner = RationPlanner{}
	}
	service := NewService(NewMemoryRepository(), planner)
	pool, err := NewPool(service, PoolConfig{
		Workers:       cfg.Workers,
		QueueCapacity: cfg.QueueCapacity,
		TaskTimeout:   cfg.TaskTimeout,
	})
	if err != nil {
		return nil, err
	}
	server := &http.Server{
		Handler:           NewAPI(service, pool),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return &App{Service: service, Pool: pool, server: server, shutdownTimeout: cfg.ShutdownTimeout}, nil
}

func (a *App) Handler() http.Handler { return a.server.Handler }

// Serve handles HTTP requests on ln until ctx is canceled (for example by
// SIGINT/SIGTERM), then shuts everything down gracefully. It returns nil
// after a clean shutdown and an error if the server failed or the shutdown
// deadline expired.
func (a *App) Serve(ctx context.Context, ln net.Listener) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- a.server.Serve(ln) }()

	select {
	case err := <-serveErr:
		// The server stopped on its own (it never returns nil here).
		return errors.Join(fmt.Errorf("http server: %w", err), a.Shutdown())
	case <-ctx.Done():
	}

	err := a.Shutdown()
	if srvErr := <-serveErr; !errors.Is(srvErr, http.ErrServerClosed) {
		err = errors.Join(err, srvErr)
	}
	return err
}

// Shutdown runs the shutdown sequence under one deadline:
//  1. the pool stops accepting tasks (new POSTs get 503),
//  2. the HTTP server stops listening and waits for in-flight requests,
//  3. the pool finishes already-accepted tasks and workers exit.
//
// If the deadline expires, unfinished tasks are canceled and the error
// wraps ErrShutdownTimeout.
func (a *App) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), a.shutdownTimeout)
	defer cancel()

	a.Pool.StopAccepting()
	log.Println("shutdown: stopped accepting tasks")

	var errs []error
	if err := a.server.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	log.Println("shutdown: http server stopped")

	if err := a.Pool.Wait(ctx); err != nil {
		errs = append(errs, err)
		log.Printf("shutdown: %v", err)
	} else {
		log.Println("shutdown: all workers finished")
	}
	return errors.Join(errs...)
}
