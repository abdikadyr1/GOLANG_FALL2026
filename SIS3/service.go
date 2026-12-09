package trailplanner

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type Repository interface {
	Save(Task) error
	Get(TaskID) (Task, error)
	Update(Task) error

	Modify(TaskID, func(*Task) error) (Task, error)
	// Remove deletes a task if allow returns nil, atomically.
	Remove(TaskID, func(Task) error) error
}

// Planner turns a trip into a ration plan. Implementations must stop and
// return ctx.Err() when ctx is canceled or its deadline expires.
type Planner interface {
	Plan(ctx context.Context, trip Trip) (RationPlan, error)
}

// RationPlanner is the real planner. Delay simulates slow work (for example
// a call to a weather service) so that asynchronous processing, timeouts and
// cancellation can be observed. The delay is interrupted when ctx ends.
type RationPlanner struct {
	Delay time.Duration
}

func (p RationPlanner) Plan(ctx context.Context, trip Trip) (RationPlan, error) {
	if err := trip.Validate(); err != nil {
		return RationPlan{}, err
	}
	if p.Delay > 0 {
		timer := time.NewTimer(p.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return RationPlan{}, ctx.Err()
		}
	}
	adjustedPerDay := trip.KcalPerDay + trip.KcalPerDay*trip.HighestPointMeters/20000
	perHiker := trip.Days * adjustedPerDay
	total := perHiker * trip.Hikers
	return RationPlan{
		Trail:                  trip.Trail,
		HighestPointMeters:     trip.HighestPointMeters,
		TotalCalories:          total,
		PerHiker:               perHiker,
		BaseCaloriesPerDay:     trip.KcalPerDay,
		AdjustedCaloriesPerDay: adjustedPerDay,
		Tip:                    "Pack roughly 10% extra calories for cold weather or a slower pace.",
	}, nil
}

type MemoryRepository struct {
	mu    sync.RWMutex
	tasks map[TaskID]Task
}

func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{tasks: make(map[TaskID]Task)}
}

func (r *MemoryRepository) Save(task Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.tasks[task.ID]; exists {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, task.ID)
	}
	r.tasks[task.ID] = cloneTask(task)
	return nil
}

func (r *MemoryRepository) Get(id TaskID) (Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	task, ok := r.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return cloneTask(task), nil
}

func (r *MemoryRepository) Update(task Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.tasks[task.ID]; !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, task.ID)
	}
	r.tasks[task.ID] = cloneTask(task)
	return nil
}

func (r *MemoryRepository) Modify(id TaskID, fn func(*Task) error) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	task = cloneTask(task)
	if err := fn(&task); err != nil {
		return Task{}, err
	}
	r.tasks[id] = cloneTask(task)
	return task, nil
}

func (r *MemoryRepository) Remove(id TaskID, allow func(Task) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.tasks[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err := allow(task); err != nil {
		return err
	}
	delete(r.tasks, id)
	return nil
}

func cloneTask(task Task) Task {
	if task.Result != nil {
		result := *task.Result
		task.Result = &result
	}
	return task
}

type Service struct {
	repo    Repository
	planner Planner
	nextID  atomic.Uint64
}

func NewService(repo Repository, planner Planner) *Service {
	return &Service{repo: repo, planner: planner}
}

func (s *Service) Create(input Trip) (Task, error) {
	if err := input.Validate(); err != nil {
		return Task{}, err
	}
	id := TaskID(fmt.Sprintf("TR-%06d", s.nextID.Add(1)))
	task := newTask(id, input)
	if err := s.repo.Save(task); err != nil {
		return Task{}, err
	}
	return task, nil
}

func (s *Service) Get(id TaskID) (Task, error) { return s.repo.Get(id) }

// Discard removes a task that was created but never accepted for processing
// (for example because the queue was full). Only pending tasks can be
// discarded, so a task that a worker may touch is never deleted.
func (s *Service) Discard(id TaskID) error {
	return s.repo.Remove(id, func(t Task) error {
		if t.State != StatePending {
			return fmt.Errorf("%w: cannot discard task in %q state", ErrInvalidState, t.State)
		}
		return nil
	})
}

// Process runs a pending task synchronously (Checkpoint 1 behaviour).
func (s *Service) Process(id TaskID) (Task, error) {
	return s.ProcessContext(context.Background(), id)
}

// ProcessContext is Process with cancellation: if ctx ends before planning
// finishes, the task becomes canceled or timed_out, never completed.
func (s *Service) ProcessContext(ctx context.Context, id TaskID) (Task, error) {
	return s.run(ctx, id, StatePending)
}

func (s *Service) run(ctx context.Context, id TaskID, from TaskState) (Task, error) {
	task, err := s.repo.Modify(id, func(t *Task) error { return t.begin(from) })
	if err != nil {
		return Task{}, err
	}

	var plan RationPlan
	var planErr error
	if ctx.Err() == nil {
		plan, planErr = s.planner.Plan(ctx, task.Input)
	}

	// The context is checked after planning, so a result produced after the
	// deadline (or by a planner that ignores ctx) is never stored as success.
	if ctxErr := ctx.Err(); ctxErr != nil {
		stopped, err := s.repo.Modify(id, func(t *Task) error { return t.interrupt(ctxErr) })
		if err != nil {
			return Task{}, err
		}
		return stopped, fmt.Errorf("processing task %s: %w", id, ctxErr)
	}

	if planErr != nil {
		failed, err := s.repo.Modify(id, func(t *Task) error { return t.fail(planErr) })
		if err != nil {
			return Task{}, err
		}
		return failed, fmt.Errorf("planning task %s: %w", id, planErr)
	}
	return s.repo.Modify(id, func(t *Task) error { return t.complete(plan) })
}
