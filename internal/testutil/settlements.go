package testutil

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testwait"
)

// Settlement is one committed task transition and the task row read right after it.
type Settlement struct {
	Task       *model.Task
	Transition repository.TaskTransition
}

// SettlementRecorder keeps every transition a task engine commits, in order;
// install Record as EngineConfig.OnTaskSettled. A recorded row may include
// writes made outside the engine after the settlement; Transition holds exactly
// what the settlement wrote.
type SettlementRecorder struct {
	tasks  repository.TaskRepository
	mu     sync.Mutex
	byTask map[int64][]Settlement
	errs   []error
	notify chan struct{}
}

func NewSettlementRecorder(tasks repository.TaskRepository) *SettlementRecorder {
	return &SettlementRecorder{tasks: tasks, byTask: make(map[int64][]Settlement), notify: make(chan struct{})}
}

func (r *SettlementRecorder) Record(claimed *model.Task, transition repository.TaskTransition) {
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Timeout)
	defer cancel()
	row, err := r.tasks.GetByID(ctx, claimed.ID)
	if err == nil && row == nil {
		err = fmt.Errorf("task %d disappeared after settlement", claimed.ID)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("recording settlement of task %d: %w", claimed.ID, err))
	} else {
		r.byTask[claimed.ID] = append(r.byTask[claimed.ID], Settlement{Task: row, Transition: transition})
	}
	close(r.notify)
	r.notify = make(chan struct{})
}

// Notify returns a channel that is closed by the next recorded settlement.
func (r *SettlementRecorder) Notify() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.notify
}

// History returns the task's recorded settlements, oldest first.
func (r *SettlementRecorder) History(taskID int64) []Settlement {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Settlement(nil), r.byTask[taskID]...)
}

func (r *SettlementRecorder) Count(taskID int64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byTask[taskID])
}

// AwaitTransition returns the first settlement of the task, oldest first, that
// satisfies match. Each settlement is offered to match once.
func (r *SettlementRecorder) AwaitTransition(t testing.TB, taskID int64, match func(Settlement) bool) Settlement {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	offered := 0
	for {
		notify := r.Notify()
		history := r.History(taskID)
		for _, settlement := range history[offered:] {
			if match(settlement) {
				return settlement
			}
		}
		offered = len(history)
		select {
		case <-notify:
		case <-deadline.C:
			t.Fatalf("task %d settled %d times without the expected transition%s", taskID, len(history), r.describe(history))
		}
	}
}

// AwaitSettlements waits until the task has settled at least count times and
// returns the settlement that reached the count.
func (r *SettlementRecorder) AwaitSettlements(t testing.TB, taskID int64, count int) Settlement {
	t.Helper()
	seen := 0
	return r.AwaitTransition(t, taskID, func(Settlement) bool {
		seen++
		return seen >= count
	})
}

func (r *SettlementRecorder) describe(history []Settlement) string {
	r.mu.Lock()
	errs := append([]error(nil), r.errs...)
	r.mu.Unlock()
	description := ""
	if len(history) > 0 {
		last := history[len(history)-1].Task
		description = fmt.Sprintf("; last status=%s resume=%s wait=%s failure=%s message=%s",
			last.Status, last.ResumeMode, deref(last.WaitReason), deref(last.FailureReason), deref(last.StatusMessage))
	}
	for _, err := range errs {
		description += "; " + err.Error()
	}
	return description
}

func deref(value *string) string {
	if value == nil {
		return "<nil>"
	}
	return *value
}
