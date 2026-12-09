package trailplanner

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// PoolConfig configures a WorkerPool.
type PoolConfig struct {
	Workers       int           // number of worker goroutines, at least 2
	QueueCapacity int           // size of the bounded queue, at least 1
	TaskTimeout   time.Duration // max processing time per task; 0 means no limit
}

type WorkerPool struct {
	service     *Service
	queue       chan TaskID
	taskTimeout time.Duration

	// ctx is the parent of every task's processing context. It is canceled
	// only when a shutdown deadline expires, to abort unfinished work.
	// It is deliberately NOT derived from any HTTP request context.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	closed  bool
	closing chan struct{} // closed when the pool stops accepting tasks

	wg        sync.WaitGroup
	done      chan struct{} // closed when every worker has exited
	closeOnce sync.Once
}

// NewWorkerPool keeps the Checkpoint 2 signature: no per-task timeout.
func NewWorkerPool(service *Service, workers, capacity int) (*WorkerPool, error) {
	return NewPool(service, PoolConfig{Workers: workers, QueueCapacity: capacity})
}

func NewPool(service *Service, cfg PoolConfig) (*WorkerPool, error) {
	if service == nil {
		return nil, fmt.Errorf("%w: service is required", ErrInvalidConfig)
	}
	if cfg.Workers < 2 {
		return nil, fmt.Errorf("%w: need at least 2 workers, got %d", ErrInvalidConfig, cfg.Workers)
	}
	if cfg.QueueCapacity < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be positive, got %d", ErrInvalidConfig, cfg.QueueCapacity)
	}
	if cfg.TaskTimeout < 0 {
		return nil, fmt.Errorf("%w: task timeout must not be negative, got %s", ErrInvalidConfig, cfg.TaskTimeout)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &WorkerPool{
		service:     service,
		queue:       make(chan TaskID, cfg.QueueCapacity),
		taskTimeout: cfg.TaskTimeout,
		ctx:         ctx,
		cancel:      cancel,
		closing:     make(chan struct{}),
		done:        make(chan struct{}),
	}
	p.wg.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go p.worker()
	}
	go func() {
		p.wg.Wait()
		p.cancel() // release the context's resources
		close(p.done)
	}()
	return p, nil
}

func (p *WorkerPool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		p.process(id)
	}
}

// process runs one task with its own context: a child of the pool context,
// limited by the per-task timeout. cancel is always called, so no timer leaks.
func (p *WorkerPool) process(id TaskID) {
	var ctx context.Context
	var cancel context.CancelFunc
	if p.taskTimeout > 0 {
		ctx, cancel = context.WithTimeout(p.ctx, p.taskTimeout)
	} else {
		ctx, cancel = context.WithCancel(p.ctx)
	}
	defer cancel()
	_, _ = p.service.run(ctx, id, StateQueued)
}

// Submit moves a pending task to queued and puts it in the queue without
// waiting. A full queue is rejected with ErrQueueFull and the task goes back
// to pending.
func (p *WorkerPool) Submit(id TaskID) (Task, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return Task{}, ErrPoolClosed
	}

	task, err := p.service.repo.Modify(id, func(t *Task) error { return t.enqueue() })
	if err != nil {
		return Task{}, err
	}

	select {
	case p.queue <- id:
		return task, nil
	default:
		if _, err := p.service.repo.Modify(id, func(t *Task) error { return t.unqueue() }); err != nil {
			return Task{}, err
		}
		return Task{}, fmt.Errorf("%w: task %s stays pending", ErrQueueFull, id)
	}
}

func (p *WorkerPool) CreateAndSubmit(trip Trip) (Task, error) {
	task, err := p.service.Create(trip)
	if err != nil {
		return Task{}, err
	}
	queued, err := p.Submit(task.ID)
	if err != nil {
		return task, err
	}
	return queued, nil
}

// StopAccepting rejects all later submissions and closes the queue. Workers
// keep draining tasks that were already accepted. Safe to call many times.
func (p *WorkerPool) StopAccepting() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.queue)
		close(p.closing)
		p.mu.Unlock()
	})
}

// Wait blocks until every worker has exited or ctx ends. If ctx ends first,
// the pool context is canceled so in-flight and still-queued tasks stop and
// are marked canceled; ErrShutdownTimeout is returned without waiting longer.
func (p *WorkerPool) Wait(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.cancel()
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

// ShutdownContext stops accepting tasks and waits for accepted ones to
// finish, bounded by ctx.
func (p *WorkerPool) ShutdownContext(ctx context.Context) error {
	p.StopAccepting()
	return p.Wait(ctx)
}

// Shutdown waits without a deadline (Checkpoint 2 behaviour).
func (p *WorkerPool) Shutdown() {
	_ = p.ShutdownContext(context.Background())
}

// Closing is closed once the pool stops accepting submissions.
func (p *WorkerPool) Closing() <-chan struct{} { return p.closing }

// Done is closed once every worker goroutine has exited.
func (p *WorkerPool) Done() <-chan struct{} { return p.done }
