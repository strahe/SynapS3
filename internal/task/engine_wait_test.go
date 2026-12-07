package task_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/testwait"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

type testEngineOptions struct {
	// repos defaults to the runtime's repositories.
	repos *repository.Repositories
	// registry defaults to the runtime's handlers with test policies.
	registry      *taskengine.Registry
	concurrency   int
	leaseDuration time.Duration
	// settlementRetryWait defaults to the runtime's.
	settlementRetryWait func(context.Context, int64, int64, time.Duration) error
	// onSettled runs after the settlement is recorded.
	onSettled func(*model.Task, repository.TaskTransition)
}

// newTestEngine builds an engine that records every settlement in the
// runtime's recorder.
func newTestEngine(t *testing.T, runtime handlerTestRuntime, options testEngineOptions) *taskengine.Engine {
	t.Helper()
	repos := options.repos
	if repos == nil {
		repos = runtime.repos
	}
	registry := options.registry
	if registry == nil {
		registry = handlerExecutionRegistry(t, runtime)
	}
	leaseDuration := options.leaseDuration
	if leaseDuration == 0 {
		leaseDuration = handlerTestLeaseDuration
	}
	settlementRetryWait := options.settlementRetryWait
	if settlementRetryWait == nil {
		settlementRetryWait = runtime.settlementRetryWait
	}
	engine, err := taskengine.NewEngine(taskengine.EngineConfig{
		Concurrency: max(options.concurrency, 1), PollInterval: handlerTestPollInterval, LeaseDuration: leaseDuration,
		SettlementRetryWait: settlementRetryWait,
		OnTaskSettled: func(task *model.Task, transition repository.TaskTransition) {
			runtime.settled.Record(task, transition)
			if options.onSettled != nil {
				options.onSettled(task, transition)
			}
		},
	}, repos, registry, slog.Default())
	if err != nil {
		t.Fatalf("new task engine: %v", err)
	}
	return engine
}

func terminalTaskStatus(status model.TaskStatus) bool {
	return status == model.TaskStatusCompleted || status == model.TaskStatusFailed || status == model.TaskStatusCancelled
}

// awaitTask waits until the task's row is in one of the given terminal
// statuses and fails as soon as it ends in another.
func awaitTask(t *testing.T, runtime handlerTestRuntime, id int64, statuses ...model.TaskStatus) *model.Task {
	t.Helper()
	if len(statuses) == 0 {
		t.Fatal("awaitTask needs at least one terminal status")
	}
	for _, status := range statuses {
		if !terminalTaskStatus(status) {
			t.Fatalf("awaitTask(%s): only terminal statuses are stable; use awaitTransition or stepTask", status)
		}
	}
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for {
		notify := runtime.settled.Notify()
		row, err := runtime.repos.Tasks.GetByID(t.Context(), id)
		if err != nil {
			t.Fatalf("get task %d: %v", id, err)
		}
		if row != nil && slices.Contains(statuses, row.Status) {
			return row
		}
		if row != nil && terminalTaskStatus(row.Status) {
			t.Fatalf("task %d ended %s, want %v: %s", id, row.Status, statuses, describeTask(row))
		}
		select {
		case <-notify:
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("task %d did not reach %v: %s", id, statuses, describeTask(row))
		}
	}
}

// awaitTransition returns the task row read right after its first recorded
// settlement that satisfies match.
func awaitTransition(t *testing.T, runtime handlerTestRuntime, id int64, match func(*model.Task) bool) *model.Task {
	t.Helper()
	return awaitSettlement(t, runtime, id, nil, match).Task
}

// awaitTransitionWaking is awaitTransition that calls wake on every poll
// interval.
func awaitTransitionWaking(t *testing.T, runtime handlerTestRuntime, id int64, wake func(), match func(*model.Task) bool) *model.Task {
	t.Helper()
	return awaitSettlement(t, runtime, id, wake, match).Task
}

// awaitSettlement returns the first recorded settlement of the task whose row
// satisfies match, calling wake, when set, on every poll interval.
func awaitSettlement(t *testing.T, runtime handlerTestRuntime, id int64, wake func(), match func(*model.Task) bool) testutil.Settlement {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	offered := 0
	for {
		notify := runtime.settled.Notify()
		history := runtime.settled.History(id)
		for _, settlement := range history[offered:] {
			if match(settlement.Task) {
				return settlement
			}
		}
		offered = len(history)
		if wake != nil {
			wake()
		}
		select {
		case <-notify:
		case <-ticker.C:
		case <-deadline.C:
			row, _ := runtime.repos.Tasks.GetByID(t.Context(), id)
			t.Fatalf("task %d settled %d times without the expected transition: %s", id, len(history), describeTask(row))
		}
	}
}

// stepTask lets an engine claim only this task, exactly claims times, and
// returns the task once the engine has stopped.
func stepTask(t *testing.T, runtime handlerTestRuntime, row *model.Task, claims int) *model.Task {
	t.Helper()
	return stepTaskWith(t, runtime, row, claims, testEngineOptions{}, nil)
}

// stepTaskWith is stepTask with engine options; afterStart, when set, runs
// while the engine is running.
func stepTaskWith(t *testing.T, runtime handlerTestRuntime, row *model.Task, claims int, options testEngineOptions, afterStart func()) *model.Task {
	t.Helper()
	if claims < 1 {
		t.Fatalf("stepTask needs at least one claim, got %d", claims)
	}
	before, err := runtime.repos.Tasks.GetByID(t.Context(), row.ID)
	if err != nil || before == nil {
		t.Fatalf("get task %d before stepping: %v", row.ID, err)
	}
	lastGeneration := before.ClaimGeneration + int64(claims)
	base := runtime.repos
	if options.repos != nil {
		base = options.repos
	}
	repos, only := singleTaskRepositories(runtime, base, row, claims)
	options.repos = repos
	options.concurrency = 1
	engine := newTestEngine(t, runtime, options)
	cancel, done := runEngine(t, engine)
	if afterStart != nil {
		afterStart()
	}
	runtime.settled.AwaitTransition(t, row.ID, func(settlement testutil.Settlement) bool {
		return settlement.Task.ClaimGeneration >= lastGeneration
	})
	stopHandlerEngine(t, cancel, done)
	if err := only.unexpectedClaim(); err != nil {
		t.Fatal(err)
	}
	current, err := runtime.repos.Tasks.GetByID(t.Context(), row.ID)
	if err != nil || current == nil {
		t.Fatalf("get stepped task %d: %v", row.ID, err)
	}
	return current
}

// singleTaskRepositories returns base with a task repository that claims only
// row, at most claims times, for an engine with concurrency 1.
func singleTaskRepositories(runtime handlerTestRuntime, base *repository.Repositories, row *model.Task, claims int) (*repository.Repositories, *singleTaskRepository) {
	var otherTypes []string
	for _, taskType := range runtime.registry.Types() {
		if taskType != row.Type {
			otherTypes = append(otherTypes, string(taskType))
		}
	}
	only := &singleTaskRepository{TaskRepository: base.Tasks, runtime: runtime, taskID: row.ID, remaining: claims, otherTypes: otherTypes}
	repos := *base
	repos.Tasks = only
	return &repos, only
}

// singleTaskRepository claims only one task, a fixed number of times.
type singleTaskRepository struct {
	repository.TaskRepository
	runtime    handlerTestRuntime
	taskID     int64
	otherTypes []string

	mu         sync.Mutex
	remaining  int
	unexpected *model.Task
}

func (r *singleTaskRepository) ClaimNext(ctx context.Context, lease time.Duration, filter repository.TaskClaimFilter) (*model.Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.remaining <= 0 {
		return nil, nil
	}
	var others []int64
	if err := r.runtime.db.NewSelect().Model((*model.Task)(nil)).Column("id").
		Where("id <> ?", r.taskID).Where("status IN (?, ?)", model.TaskStatusPending, model.TaskStatusRunning).
		Scan(ctx, &others); err != nil {
		return nil, err
	}
	filter.ExcludedTaskIDs = append(filter.ExcludedTaskIDs, others...)
	filter.ExcludedTypes = append(filter.ExcludedTypes, r.otherTypes...)
	claimed, err := r.TaskRepository.ClaimNext(ctx, lease, filter)
	if claimed == nil || err != nil {
		return claimed, err
	}
	if claimed.ID != r.taskID && r.unexpected == nil {
		r.unexpected = claimed
	}
	if claimed.ID == r.taskID {
		r.remaining--
	}
	return claimed, nil
}

func (r *singleTaskRepository) unexpectedClaim() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unexpected == nil {
		return nil
	}
	return fmt.Errorf("stepping task %d also claimed task %d (%s)", r.taskID, r.unexpected.ID, r.unexpected.Type)
}

// waitForFaultCount waits until an injected fault counted by the sequence has
// fired at least count times.
func waitForFaultCount(t *testing.T, runtime handlerTestRuntime, sequence string, count int64) {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for {
		var fired int64
		var called bool
		if err := runtime.db.NewRaw("SELECT last_value, is_called FROM "+sequence).Scan(t.Context(), &fired, &called); err != nil {
			t.Fatalf("read fault count %s: %v", sequence, err)
		}
		if called && fired >= count {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("fault %s fired %d times, want %d", sequence, fired, count)
		}
	}
}

// awaitAbandonedClaim waits until the engine has given up the task's claim
// without settling it: running, marked for recovery, with a shortened lease.
func awaitAbandonedClaim(t *testing.T, runtime handlerTestRuntime, id int64) *model.Task {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for {
		row, err := runtime.repos.Tasks.GetByID(t.Context(), id)
		if err != nil {
			t.Fatalf("get task %d: %v", id, err)
		}
		if row != nil && row.Status == model.TaskStatusRunning && row.ResumeMode == model.TaskResumeModeRecover &&
			row.LeaseUntil != nil && row.LeaseUntil.Before(time.Now().Add(2*handlerTestPollInterval)) {
			return row
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("task %d claim was not abandoned: %s", id, describeTask(row))
		}
	}
}

// awaitCacheUsage waits until cache usage has dropped to atMost bytes, calling
// wake, when set, while it waits.
func awaitCacheUsage(t *testing.T, runtime handlerTestRuntime, usage func() int64, atMost int64, wake func()) {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for usage() > atMost {
		if wake != nil {
			wake()
		}
		select {
		case <-runtime.settled.Notify():
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("cache usage = %d bytes, want at most %d", usage(), atMost)
		}
	}
}

// awaitScheduledTask waits until the schedule has dispatched the task with this
// identity.
func awaitScheduledTask(t *testing.T, runtime handlerTestRuntime, taskType model.TaskType, subjectType, subjectKey string, generation int64) *model.Task {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for {
		row, err := runtime.repos.Tasks.GetByIdentity(t.Context(), taskType, subjectType, subjectKey, generation)
		if err != nil {
			t.Fatalf("get scheduled %s task %d: %v", taskType, generation, err)
		}
		if row != nil {
			return row
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("schedule did not dispatch %s task %d", taskType, generation)
		}
	}
}

// waitForCalls waits until a fake has been called at least want times.
func waitForCalls(t *testing.T, calls *atomic.Int64, want int64) {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for calls.Load() < want {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("fake called %d times, want %d", calls.Load(), want)
		}
	}
}

func describeTask(row *model.Task) string {
	if row == nil {
		return "<no task>"
	}
	return fmt.Sprintf("status=%s resume=%s generation=%d retries=%d wait=%s failure=%s error=%s message=%s",
		row.Status, row.ResumeMode, row.ClaimGeneration, row.RetryCount,
		derefTaskField(row.WaitReason), derefTaskField(row.FailureReason), derefTaskField(row.LastError), derefTaskField(row.StatusMessage))
}

func derefTaskField(value *string) string {
	if value == nil {
		return "<nil>"
	}
	return *value
}
