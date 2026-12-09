package trailplanner

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

type TaskID string

type TaskState string

const (
	StatePending    TaskState = "pending"
	StateQueued     TaskState = "queued"
	StateProcessing TaskState = "processing"
	StateCompleted  TaskState = "completed"
	StateFailed     TaskState = "failed"
	StateCanceled   TaskState = "canceled"
	StateTimedOut   TaskState = "timed_out"
)

var (
	ErrNotFound        = errors.New("task not found")
	ErrInvalidInput    = errors.New("invalid task input")
	ErrInvalidState    = errors.New("invalid task state transition")
	ErrAlreadyExists   = errors.New("task already exists")
	ErrQueueFull       = errors.New("task queue is full")
	ErrPoolClosed      = errors.New("worker pool is stopped")
	ErrInvalidConfig   = errors.New("invalid worker pool configuration")
	ErrShutdownTimeout = errors.New("shutdown deadline exceeded")
)

type Trip struct {
	Trail              string
	HighestPointMeters int
	Days               int
	Hikers             int
	KcalPerDay         int
}

func (t Trip) Validate() error {
	if strings.TrimSpace(t.Trail) == "" {
		return fmt.Errorf("%w: trail name is required", ErrInvalidInput)
	}
	if t.HighestPointMeters < 0 || t.HighestPointMeters > 9000 {
		return fmt.Errorf("%w: highest point must be between 0 and 9000 meters", ErrInvalidInput)
	}
	if t.Days < 1 || t.Days > 30 {
		return fmt.Errorf("%w: days must be between 1 and 30", ErrInvalidInput)
	}
	if t.Hikers < 1 || t.Hikers > 20 {
		return fmt.Errorf("%w: hikers must be between 1 and 20", ErrInvalidInput)
	}
	if t.KcalPerDay < 1000 || t.KcalPerDay > 6000 {
		return fmt.Errorf("%w: daily calories must be between 1000 and 6000", ErrInvalidInput)
	}
	return nil
}

type RationPlan struct {
	Trail                  string
	HighestPointMeters     int
	TotalCalories          int
	PerHiker               int
	BaseCaloriesPerDay     int
	AdjustedCaloriesPerDay int
	Tip                    string
}

type Task struct {
	ID     TaskID
	Input  Trip
	State  TaskState
	Result *RationPlan
	Error  string
}

func newTask(id TaskID, input Trip) Task {
	return Task{ID: id, Input: input, State: StatePending}
}

func (t *Task) enqueue() error {
	if t.State != StatePending {
		return fmt.Errorf("%w: cannot submit task in %q state", ErrInvalidState, t.State)
	}
	t.State = StateQueued
	return nil
}

func (t *Task) unqueue() error {
	if t.State != StateQueued {
		return fmt.Errorf("%w: cannot unqueue task in %q state", ErrInvalidState, t.State)
	}
	t.State = StatePending
	return nil
}

func (t *Task) begin(from TaskState) error {
	if t.State != from {
		return fmt.Errorf("%w: cannot process task in %q state", ErrInvalidState, t.State)
	}
	t.State = StateProcessing
	return nil
}

func (t *Task) complete(plan RationPlan) error {
	if t.State != StateProcessing {
		return fmt.Errorf("%w: cannot complete task in %q state", ErrInvalidState, t.State)
	}
	t.Result = &plan
	t.State = StateCompleted
	return nil
}

func (t *Task) fail(err error) error {
	if t.State != StateProcessing {
		return fmt.Errorf("%w: cannot fail task in %q state", ErrInvalidState, t.State)
	}
	t.Error = err.Error()
	t.State = StateFailed
	return nil
}

// interrupt records that processing stopped because its context ended.
// A task whose deadline expired becomes timed_out; any other cancellation
// becomes canceled. Neither state carries a result.
func (t *Task) interrupt(cause error) error {
	if t.State != StateProcessing {
		return fmt.Errorf("%w: cannot interrupt task in %q state", ErrInvalidState, t.State)
	}
	t.Result = nil
	t.Error = cause.Error()
	if errors.Is(cause, context.DeadlineExceeded) {
		t.State = StateTimedOut
	} else {
		t.State = StateCanceled
	}
	return nil
}
