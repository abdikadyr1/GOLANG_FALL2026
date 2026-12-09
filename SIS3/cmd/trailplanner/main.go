package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	planner "trailplanner"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	workers := flag.Int("workers", 3, "number of worker goroutines (>= 2)")
	queue := flag.Int("queue", 5, "task queue capacity (>= 1)")
	workDelay := flag.Duration("work-delay", 2*time.Second, "simulated processing time per task")
	taskTimeout := flag.Duration("task-timeout", 5*time.Second, "max processing time per task (0 = no limit)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "max time to wait during graceful shutdown")
	flag.Parse()

	if err := run(*addr, planner.Config{
		Workers:         *workers,
		QueueCapacity:   *queue,
		TaskTimeout:     *taskTimeout,
		ShutdownTimeout: *shutdownTimeout,
		Planner:         planner.RationPlanner{Delay: *workDelay},
	}); err != nil {
		log.Printf("exit with error: %v", err)
		os.Exit(1)
	}
	log.Println("bye")
}

func run(addr string, cfg planner.Config) error {
	// ctx is canceled on Ctrl+C (SIGINT) or SIGTERM; that starts shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app, err := planner.NewApp(cfg)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		app.Pool.Shutdown()
		return err
	}
	log.Printf("listening on %s (workers=%d, queue=%d, task timeout=%s)",
		ln.Addr(), cfg.Workers, cfg.QueueCapacity, cfg.TaskTimeout)
	return app.Serve(ctx, ln)
}
