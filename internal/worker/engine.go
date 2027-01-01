package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
)

type EngineConfig struct {
	Concurrency   int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	OnTaskSettled func(*model.Task, repository.TaskTransition)
	// SettlementRetryWait overrides waiting after the claim's lease is renewed.
	// A nil callback uses lease-preserving waits with the engine's retry schedule.
	SettlementRetryWait func(context.Context, int64, int64, time.Duration) error
}

// leaseShortenTimeout bounds one attempt to shorten an uncertain claim's lease.
const leaseShortenTimeout = 5 * time.Second

// Engine is the only task claimant and lease owner.
type Engine struct {
	config                EngineConfig
	repos                 *repository.Repositories
	registry              *Registry
	logger                *slog.Logger
	recoveryMu            sync.Mutex
	recovery              map[recoveryRequest]struct{}
	recoveryWake          chan struct{}
	settlementRetryDelays []time.Duration
	renewalRetryDelays    []time.Duration
	lastTick              atomic.Int64
}

type recoveryRequest struct {
	id         int64
	generation int64
}

func NewEngine(config EngineConfig, repos *repository.Repositories, registry *Registry, logger *slog.Logger) (*Engine, error) {
	if config.Concurrency < 1 || config.PollInterval <= 0 || config.LeaseDuration <= config.PollInterval {
		return nil, errors.New("invalid task engine configuration")
	}
	if repos == nil || repos.Tasks == nil || registry == nil {
		return nil, errors.New("task engine requires repositories and registry")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := registry.freeze(); err != nil {
		return nil, fmt.Errorf("freezing task registry: %w", err)
	}
	return &Engine{
		config: config, repos: repos, registry: registry, logger: logger,
		recovery:              make(map[recoveryRequest]struct{}),
		recoveryWake:          make(chan struct{}, 1),
		settlementRetryDelays: []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second},
		renewalRetryDelays:    []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second},
	}, nil
}

func (e *Engine) Name() string { return "tasks" }

func (e *Engine) Healthy() bool {
	last := time.Unix(0, e.lastTick.Load())
	return !last.IsZero() && time.Since(last) <= maxDuration(3*e.config.PollInterval, time.Minute)
}

func (e *Engine) Run(ctx context.Context) error {
	service, _ := NewService(e.registry, e.repos)
	if err := service.bootstrap(ctx); err != nil {
		return err
	}
	var workers sync.WaitGroup
	workers.Go(func() {
		e.runRecoveryQueue(ctx)
	})
	workers.Go(func() {
		for ctx.Err() == nil {
			if err := service.dispatchSchedules(ctx); err != nil {
				e.logger.Error("dispatching task schedules", "error", err)
			}
			if !sleepContext(ctx, e.config.PollInterval) {
				return
			}
		}
	})
	e.runDispatcher(ctx)
	workers.Wait()
	return nil
}

func (e *Engine) runDispatcher(ctx context.Context) {
	active := make(map[int64]model.TaskType)
	activeByType := make(map[model.TaskType]int)
	finished := make(chan int64, e.config.Concurrency)
	var invocations sync.WaitGroup
	defer invocations.Wait()
	ticker := time.NewTicker(e.config.PollInterval)
	defer ticker.Stop()
	release := func(id int64) {
		taskType := active[id]
		delete(active, id)
		activeByType[taskType]--
		if activeByType[taskType] == 0 {
			delete(activeByType, taskType)
		}
	}
	for ctx.Err() == nil {
		e.lastTick.Store(time.Now().UnixNano())
		for draining := true; draining; {
			select {
			case id := <-finished:
				release(id)
			default:
				draining = false
			}
		}
		for len(active) < e.config.Concurrency && ctx.Err() == nil {
			filter := repository.TaskClaimFilter{}
			for taskType, count := range activeByType {
				definition, ok := e.registry.Definition(taskType)
				if ok && definition.MaxConcurrency > 0 && count >= definition.MaxConcurrency {
					filter.ExcludedTypes = append(filter.ExcludedTypes, string(taskType))
				}
			}
			for id := range active {
				filter.ExcludedTaskIDs = append(filter.ExcludedTaskIDs, id)
			}
			claimed, err := e.repos.Tasks.ClaimNext(ctx, e.config.LeaseDuration, filter)
			if err != nil {
				if ctx.Err() == nil {
					e.logger.Error("claiming task", "error", err)
				}
				break
			}
			if claimed == nil {
				break
			}
			// Only this loop admits executions, so the filtered type's capacity
			// remains available until its claim is registered here.
			active[claimed.ID] = claimed.Type
			activeByType[claimed.Type]++
			invocations.Go(func() {
				defer func() { finished <- claimed.ID }()
				e.executeClaimSafely(ctx, claimed)
			})
		}
		select {
		case <-ctx.Done():
			return
		case id := <-finished:
			release(id)
		case <-ticker.C:
		}
	}
}

func (e *Engine) executeClaimSafely(parent context.Context, claimed *model.Task) {
	defer func() {
		if recovered := recover(); recovered != nil {
			e.logger.Error("task execution panicked outside the handler boundary",
				"task_id", claimed.ID,
				"task_type", claimed.Type,
				"claim_generation", claimed.ClaimGeneration,
				"error", recovered,
				"stack", string(debug.Stack()),
			)
			e.abandonClaim(claimed)
		}
	}()
	e.executeClaim(parent, claimed)
}

func (e *Engine) executeClaim(parent context.Context, claimed *model.Task) {
	logger := e.logger.With("task_id", claimed.ID, "task_type", claimed.Type, "claim_generation", claimed.ClaimGeneration)
	handler, ok := e.registry.Handler(claimed.Type)
	if !ok {
		logger.Error("claimed task has no registered handler")
		if e.failClaim(parent, claimed, failureHandlerUnavailable, fmt.Errorf("no handler is registered for task type %q", claimed.Type)) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	definition, ok := e.registry.Definition(claimed.Type)
	if !ok {
		logger.Error("claimed task definition is unavailable")
		if e.failClaim(parent, claimed, failureHandlerUnavailable, fmt.Errorf("no definition is registered for task type %q", claimed.Type)) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	policy := definition.Policy
	if claimed.InputVersion != definition.InputVersion {
		logger.Error("claimed task input version is unsupported", "input_version", claimed.InputVersion, "current_version", definition.InputVersion)
		if e.failClaim(parent, claimed, failureInputVersionUnsupported, fmt.Errorf("task input version %d is unsupported", claimed.InputVersion)) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	canonical, err := canonicalizeInput(definition.Codec, claimed.Input)
	if err != nil {
		logger.Error("claimed task input is invalid", "error", err)
		reason := failureInvalidInput
		if errors.Is(err, ErrCodecPanic) {
			reason = failureInputCodecPanic
		}
		if e.failClaim(parent, claimed, reason, err) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	// PostgreSQL JSONB may normalize whitespace and key order. Handler input is
	// always the codec's canonical representation.
	claimed.Input = canonical

	handlerCtx, cancelHandler := context.WithCancel(parent)
	defer cancelHandler()
	var leaseSafe atomic.Bool
	leaseSafe.Store(true)
	stopRenewal := make(chan struct{})
	renewalStopped := make(chan struct{})
	go e.renewLease(handlerCtx, claimed, &leaseSafe, cancelHandler, stopRenewal, renewalStopped)
	renewalDone := false
	stopLeaseRenewal := func() {
		if renewalDone {
			return
		}
		close(stopRenewal)
		<-renewalStopped
		renewalDone = true
	}
	defer stopLeaseRenewal()
	invocationCtx := handlerCtx
	if policy.InvocationTimeout > 0 {
		var cancel context.CancelFunc
		invocationCtx, cancel = context.WithTimeout(handlerCtx, policy.InvocationTimeout)
		defer cancel()
	}

	execution := Execution{
		task:   *claimed,
		policy: policy,
		checkpoint: func(ctx context.Context, value any, settlement Settlement, startWork, obtainedEvidence bool) error {
			// Evidence an effect already returned is fenced by ValidateClaim alone:
			// shutdown marks the lease unsafe before the claim actually expires.
			if !obtainedEvidence && !leaseSafe.Load() {
				return repository.ErrTaskLeaseLost
			}
			checkpoint, err := json.Marshal(value)
			if err != nil {
				return fmt.Errorf("encoding checkpoint: %w", err)
			}
			return e.repos.WithTx(ctx, func(txRepos *repository.Repositories) error {
				if err := txRepos.Tasks.ValidateClaim(ctx, claimed.ID, claimed.ClaimGeneration); err != nil {
					return err
				}
				if settlement != nil {
					if err := invokeSettlement(ctx, settlement, txRepos); err != nil {
						return err
					}
				}
				if err := txRepos.Tasks.WriteCheckpoint(ctx, claimed.ID, claimed.ClaimGeneration, checkpoint); err != nil {
					return err
				}
				if startWork {
					return txRepos.Tasks.MarkWorkStarted(ctx, claimed.ID, claimed.ClaimGeneration, time.Now())
				}
				return nil
			})
		},
		admit: func(ctx context.Context, key string, value any, settlement Settlement) error {
			if !leaseSafe.Load() {
				return repository.ErrTaskLeaseLost
			}
			checkpoint, err := json.Marshal(value)
			if err != nil {
				return err
			}
			return e.repos.WithTx(ctx, func(tx *repository.Repositories) error {
				if err := tx.Tasks.AdmitEffect(ctx, claimed.ID, claimed.ClaimGeneration, key, checkpoint); err != nil {
					return err
				}
				if settlement != nil {
					if err := invokeSettlement(ctx, settlement, tx); err != nil {
						return err
					}
				}
				return nil
			})
		},
		observe: func(ctx context.Context, key string) (time.Time, error) {
			var start time.Time
			err := e.repos.WithTx(ctx, func(tx *repository.Repositories) error {
				var err error
				start, err = tx.Tasks.ObserveOperation(ctx, claimed.ID, claimed.ClaimGeneration, key)
				return err
			})
			return start, err
		},
		resolve: func(ctx context.Context, key string, value any, settlement Settlement) error {
			checkpoint, err := json.Marshal(value)
			if err != nil {
				return err
			}
			return e.repos.WithTx(ctx, func(tx *repository.Repositories) error {
				if err := tx.Tasks.ResolveOperation(ctx, claimed.ID, claimed.ClaimGeneration, key); err != nil {
					return err
				}
				if err := tx.Tasks.WriteCheckpoint(ctx, claimed.ID, claimed.ClaimGeneration, checkpoint); err != nil {
					return err
				}
				if settlement != nil {
					return invokeSettlement(ctx, settlement, tx)
				}
				return nil
			})
		},
	}

	if definition.WorkStart == WorkStartOnHandler {
		if !leaseSafe.Load() {
			stopLeaseRenewal()
			e.abandonClaim(claimed)
			return
		}
		if err := e.repos.Tasks.MarkWorkStarted(handlerCtx, claimed.ID, claimed.ClaimGeneration, time.Now()); err != nil {
			logger.Error("recording task work start", "error", err)
			stopLeaseRenewal()
			e.abandonClaim(claimed)
			return
		}
	}
	result, panicked := invokeHandler(invocationCtx, handler, execution)
	if result.release != nil {
		defer result.release()
	}
	if panicked != nil {
		logger.Error("task handler panicked", "error", panicked, "stack", string(debug.Stack()))
		stopLeaseRenewal()
		if e.failClaim(parent, claimed, failureHandlerPanic, fmt.Errorf("task handler panicked: %v", panicked)) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	if invocationCtx.Err() != nil && parent.Err() == nil && leaseSafe.Load() && (result.kind == resultWait || result.kind == resultInvalid) {
		// Preserve observed terminal results and evidence returned by the handler.
		result = Retry(errors.Join(invocationCtx.Err(), result.diagnostic), "invocation_timeout", result.settlement).
			WithRetrySettlements(result.onRetry, result.onExhausted).WithContentionSettlement(result.contentionSettlement)
	}
	if parent.Err() != nil || !leaseSafe.Load() {
		logger.Warn("task result discarded because the lease is uncertain")
		stopLeaseRenewal()
		e.abandonClaim(claimed)
		return
	}
	if errors.Is(result.err, repository.ErrTaskIdentityContended) || errors.Is(result.err, repository.ErrRepositoryContended) {
		// Database contention cannot allocate another business opportunity or
		// authorize a failed settlement of an unresolved external effect.
		result = Wait(model.TaskResumeModeRecover, "database_contention", "Waiting to continue", result.contentionSettlement).WithDiagnostic(result.err)
	}
	resultErr := validateResult(result, claimed)
	if result.observationWindow != nil && definition.Policy.ObservationWindow <= 0 {
		resultErr = ErrInvalidResult
	}
	if err := resultErr; err != nil {
		logger.Error("task handler returned an invalid result", "error", err)
		stopLeaseRenewal()
		if e.failClaim(parent, claimed, failureInvalidResult, err) != nil {
			e.abandonClaim(claimed)
		}
		return
	}
	stopLeaseRenewal()
	if err := e.commitResult(parent, claimed, result); err != nil {
		logger.Error("settling task result", "error", err)
		e.abandonClaim(claimed)
	}
}

// Failure reasons the Engine records when it fails a claim itself.
const (
	failureHandlerUnavailable      = "handler_unavailable"
	failureInputVersionUnsupported = "input_version_unsupported"
	failureInvalidInput            = "invalid_input"
	failureInputCodecPanic         = "input_codec_panic"
	failureHandlerPanic            = "handler_panic"
	failureInvalidResult           = "invalid_result"
)

// RecoverableEngineFailure reports whether a failure the Engine recorded
// itself may succeed on a later retry, for example once a build that can run
// the task is deployed. Manual Retry runs in recover mode, which inspects the
// recorded evidence before any new external effect, so retrying is as safe as
// recovering after a crash at the same point. An input whose hash no longer
// matches is corrupt and never recovers.
func RecoverableEngineFailure(reason string) bool {
	switch reason {
	case failureHandlerUnavailable, failureInputVersionUnsupported, failureInvalidInput,
		failureInputCodecPanic, failureHandlerPanic, failureInvalidResult:
		return true
	default:
		return false
	}
}

func (e *Engine) failClaim(ctx context.Context, claimed *model.Task, reason string, cause error) error {
	var settlement Settlement
	if definition, ok := e.registry.Definition(claimed.Type); ok && definition.OnEngineFailure != nil {
		settlement = definition.OnEngineFailure(claimed, reason)
	}
	if err := e.commitResult(ctx, claimed, Fail(cause, reason, settlement)); err != nil {
		e.logger.Error("recording task engine failure", "task_id", claimed.ID, "claim_generation", claimed.ClaimGeneration, "error", err)
		return err
	}
	return nil
}

func invokeHandler(ctx context.Context, handler Handler, execution Execution) (result Result, panicValue any) {
	defer func() {
		panicValue = recover()
	}()
	if execution.Mode() == model.TaskResumeModeRecover {
		return handler.Recover(ctx, execution), nil
	}
	return handler.Execute(ctx, execution), nil
}

func validateResult(result Result, _ *model.Task) error {
	if result.diagnostic != nil && result.kind != resultWait {
		return ErrInvalidResult
	}
	if window := result.observationWindow; window != nil {
		if result.kind != resultWait || !result.observationWait || result.waitUntil != nil || strings.TrimSpace(window.stageKey) == "" || window.timeoutErr == nil || (window.timeoutRetryMode != model.TaskResumeModeExecute && window.timeoutRetryMode != model.TaskResumeModeRecover) {
			return ErrInvalidResult
		}
	}
	switch result.kind {
	case resultComplete:
		return nil
	case resultFail:
		if result.err == nil || result.failureReason == "" {
			return ErrInvalidResult
		}
		return nil
	case resultCancel:
		return nil
	case resultWait:
		if result.err != nil || (result.waitUntil != nil && result.waitUntil.IsZero()) || (result.resumeMode != model.TaskResumeModeExecute && result.resumeMode != model.TaskResumeModeRecover) {
			return ErrInvalidResult
		}
		return nil
	case resultRetry:
		if result.err == nil || result.failureReason == "" || (result.resumeMode != model.TaskResumeModeExecute && result.resumeMode != model.TaskResumeModeRecover) {
			return ErrInvalidResult
		}
		return nil
	case resultInvalid:
		return ErrInvalidResult
	default:
		return ErrInvalidResult
	}
}

func (e *Engine) commitResult(ctx context.Context, claimed *model.Task, result Result) error {
	var transition repository.TaskTransition
	var lastErr error
	var diagnosticChanged bool
	for _, delay := range e.settlementRetryDelays {
		if delay > 0 {
			if err := e.waitSettlementRetry(ctx, claimed, delay); err != nil {
				return err
			}
		}
		leaseUntil, err := e.repos.Tasks.RenewLease(ctx, claimed.ID, claimed.ClaimGeneration, e.config.LeaseDuration)
		if err != nil {
			return err
		}
		settlementDeadline := leaseUntil.Add(-e.config.LeaseDuration / 3)
		if !time.Now().Before(settlementDeadline) {
			return repository.ErrTaskLeaseLost
		}
		settlementCtx, cancel := context.WithDeadline(ctx, settlementDeadline)
		lastErr = e.repos.WithTx(settlementCtx, func(txRepos *repository.Repositories) error {
			if err := txRepos.Tasks.ValidateClaim(settlementCtx, claimed.ID, claimed.ClaimGeneration); err != nil {
				return err
			}
			current, err := txRepos.Tasks.GetForUpdate(settlementCtx, claimed.ID)
			if err != nil {
				return err
			}
			effective, observation, err := e.observationResult(current, result, time.Now())
			if err != nil {
				return err
			}
			transition = e.transitionFor(current, effective)
			diagnosticChanged = effective.kind == resultWait && transition.LastError != nil && dereference(current.LastError) != *transition.LastError
			if observation != nil && transition.Observation == nil {
				transition.Observation = observation
			}
			if effective.kind == resultRetry {
				if transition.IncrementRetry && effective.onRetry != nil {
					if err := effective.onRetry(settlementCtx, txRepos, transition.AvailableAt); err != nil {
						return err
					}
				}
				if !transition.IncrementRetry && effective.onExhausted != nil {
					if err := invokeSettlement(settlementCtx, effective.onExhausted, txRepos); err != nil {
						return err
					}
				}
			}
			if effective.settlement != nil {
				if err := invokeSettlement(settlementCtx, effective.settlement, txRepos); err != nil {
					return err
				}
			}
			if err := e.settleSchedule(settlementCtx, txRepos, claimed, transition); err != nil {
				return err
			}
			return txRepos.Tasks.Settle(settlementCtx, claimed.ID, claimed.ClaimGeneration, transition)
		})
		cancel()
		if lastErr == nil {
			if diagnosticChanged {
				e.logger.Warn("task observation failed", "task_id", claimed.ID, "task_type", claimed.Type,
					"subject_type", claimed.SubjectType, "subject_key", claimed.SubjectKey, "error", *transition.LastError)
			}
			e.notifyTaskSettled(claimed, transition)
			return nil
		}
		if errors.Is(lastErr, repository.ErrTaskLeaseLost) {
			return lastErr
		}
	}
	return lastErr
}

func (e *Engine) observationResult(current *model.Task, result Result, now time.Time) (Result, *repository.TaskObservationPatch, error) {
	window := result.observationWindow
	if window == nil {
		return result, nil, nil
	}
	var runtime model.TaskRuntime
	if err := json.Unmarshal(current.Runtime, &runtime); err != nil {
		return Result{}, nil, fmt.Errorf("decoding task observation: %w", err)
	}
	state := runtime.Observation
	if state != nil && (state.Key == "" || state.StartedAt.IsZero()) {
		return Result{}, nil, fmt.Errorf("invalid task observation state: %w", repository.ErrInvalidInput)
	}
	if state == nil || state.Key != window.stageKey {
		state = &model.TaskObservation{Key: window.stageKey, StartedAt: now.UTC()}
	}
	definition, _ := e.registry.Definition(current.Type)
	deadline := state.StartedAt.Add(definition.Policy.ObservationWindow)
	if !now.Before(deadline) {
		result.kind = resultRetry
		result.resumeMode = window.timeoutRetryMode
		result.err = errors.Join(window.timeoutErr, result.diagnostic)
		result.diagnostic = nil
		result.failureReason = "observation_window_expired"
		result.waitReason = ""
		result.message = ""
		result.observationWindow = nil
		return result, nil, nil
	}
	next := now.Add(definition.Policy.ObservationInterval)
	if deadline.Before(next) {
		next = deadline
	}
	result.waitUntil = &next
	return result, &repository.TaskObservationPatch{State: state}, nil
}

func (e *Engine) notifyTaskSettled(claimed *model.Task, transition repository.TaskTransition) {
	if e.config.OnTaskSettled == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			e.logger.Error("task settlement callback panicked", "task_id", claimed.ID, "panic", recovered)
		}
	}()
	e.config.OnTaskSettled(claimed, transition)
}

func (e *Engine) waitSettlementRetry(ctx context.Context, claimed *model.Task, delay time.Duration) error {
	if _, err := e.repos.Tasks.RenewLease(ctx, claimed.ID, claimed.ClaimGeneration, e.config.LeaseDuration); err != nil {
		return err
	}
	if e.config.SettlementRetryWait != nil {
		return e.config.SettlementRetryWait(ctx, claimed.ID, claimed.ClaimGeneration, delay)
	}
	deadline := time.Now().Add(delay)
	interval := minDuration(30*time.Second, e.config.LeaseDuration/3)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		wait := minDuration(interval, remaining)
		if !sleepContext(ctx, wait) {
			return ctx.Err()
		}
		if wait == remaining {
			return nil
		}
		if _, err := e.repos.Tasks.RenewLease(ctx, claimed.ID, claimed.ClaimGeneration, e.config.LeaseDuration); err != nil {
			return err
		}
	}
}

func invokeSettlement(ctx context.Context, settlement Settlement, repos *repository.Repositories) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("task settlement panicked: %v", recovered)
		}
	}()
	return settlement(ctx, repos)
}

func (e *Engine) transitionFor(claimed *model.Task, result Result) repository.TaskTransition {
	now := time.Now()
	transition := repository.TaskTransition{
		WorkStartedAt: result.workStartedAt,
		ResumeMode:    model.TaskResumeModeRecover,
		WaitReason:    textPointer(result.waitReason),
		FailureReason: textPointer(result.failureReason),
		LastError:     errorPointer(result.err),
		StatusMessage: textPointer(result.message),
	}
	switch result.kind {
	case resultComplete:
		transition.Status = model.TaskStatusCompleted
	case resultWait:
		transition.Status = model.TaskStatusPending
		transition.LastError = errorPointer(result.diagnostic)
		transition.ResumeMode = result.resumeMode
		definition, _ := e.registry.Definition(claimed.Type)
		interval := e.config.PollInterval
		if result.observationWait {
			interval = definition.Policy.ObservationInterval
		} else if definition.Policy.WaitInterval > 0 {
			interval = definition.Policy.WaitInterval
		}
		transition.AvailableAt = now.Add(interval)
		if result.waitUntil != nil {
			transition.AvailableAt = *result.waitUntil
			if transition.AvailableAt.Before(now) {
				transition.AvailableAt = now
			}
		}
	case resultRetry:
		definition, _ := e.registry.Definition(claimed.Type)
		policy := definition.Policy
		if claimed.RetryCount >= policy.MaxAttempts-1 {
			transition.Status = model.TaskStatusFailed
			transition.FailureReason = textPointer("attempts_exhausted")
		} else {
			delay := policy.Backoff.delay(claimed.RetryCount)
			transition.ResumeMode = result.resumeMode
			transition.IncrementRetry = true
			transition.Status = model.TaskStatusPending
			transition.AvailableAt = now.Add(delay)
		}
	case resultFail:
		transition.Status = model.TaskStatusFailed
	case resultCancel:
		transition.Status = model.TaskStatusCancelled
	case resultInvalid:
		return transition
	}
	if transition.IncrementRetry || transition.Status != model.TaskStatusPending {
		transition.Observation = &repository.TaskObservationPatch{}
	}
	return transition
}

func (e *Engine) renewLease(
	ctx context.Context,
	claimed *model.Task,
	leaseSafe *atomic.Bool,
	cancel context.CancelFunc,
	stop <-chan struct{},
	stopped chan<- struct{},
) {
	defer close(stopped)
	interval := minDuration(30*time.Second, e.config.LeaseDuration/3)
	confirmedUntil := time.Now().Add(e.config.LeaseDuration)
	if claimed.LeaseUntil != nil && claimed.LeaseUntil.After(time.Now()) {
		confirmedUntil = *claimed.LeaseUntil
	}
	safetyMargin := e.config.LeaseDuration / 3
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			leaseSafe.Store(false)
			return
		case <-stop:
			return
		case <-timer.C:
		}
		deadline := confirmedUntil.Add(-safetyMargin)
		var (
			err     error
			renewed time.Time
		)
		for attempt, delay := range e.renewalRetryDelays {
			if attempt > 0 {
				retry, stopped := waitRenewalRetry(ctx, stop, deadline, delay)
				if stopped {
					return
				}
				if !retry {
					leaseSafe.Store(false)
					cancel()
					return
				}
			}
			if !time.Now().Before(deadline) {
				err = context.DeadlineExceeded
				break
			}
			renewCtx, cancelRenew := context.WithDeadline(ctx, deadline)
			renewed, err = e.repos.Tasks.RenewLease(renewCtx, claimed.ID, claimed.ClaimGeneration, e.config.LeaseDuration)
			cancelRenew()
			if err == nil {
				confirmedUntil = renewed
				e.lastTick.Store(time.Now().UnixNano())
				break
			}
			if errors.Is(err, repository.ErrTaskLeaseLost) {
				break
			}
		}
		if err != nil {
			leaseSafe.Store(false)
			cancel()
			return
		}
		timer.Reset(interval)
	}
}

func waitRenewalRetry(ctx context.Context, stop <-chan struct{}, deadline time.Time, delay time.Duration) (retry, stopped bool) {
	remaining := time.Until(deadline)
	if remaining <= 0 || delay >= remaining {
		return false, false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, false
	case <-stop:
		return false, true
	case <-timer.C:
		return true, false
	}
}

func (e *Engine) abandonClaim(claimed *model.Task) {
	ctx, cancel := context.WithTimeout(context.Background(), leaseShortenTimeout)
	defer cancel()
	err := e.repos.Tasks.ShortenLease(ctx, claimed.ID, claimed.ClaimGeneration, e.config.PollInterval)
	if err == nil || errors.Is(err, repository.ErrTaskLeaseLost) {
		return
	}
	e.enqueueRecovery(recoveryRequest{id: claimed.ID, generation: claimed.ClaimGeneration})
}

func (e *Engine) runRecoveryQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		request, ok := e.nextRecovery()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-e.recoveryWake:
				continue
			}
		}
		recoveryCtx, cancel := context.WithTimeout(context.Background(), leaseShortenTimeout)
		err := e.repos.Tasks.ShortenLease(recoveryCtx, request.id, request.generation, e.config.PollInterval)
		cancel()
		if err != nil && !errors.Is(err, repository.ErrTaskLeaseLost) {
			e.logger.Error("shortening uncertain task lease", "task_id", request.id, "claim_generation", request.generation, "error", err)
			if sleepContext(ctx, e.config.PollInterval) {
				e.enqueueRecovery(request)
			}
		}
	}
}

func (e *Engine) enqueueRecovery(request recoveryRequest) {
	e.recoveryMu.Lock()
	e.recovery[request] = struct{}{}
	e.recoveryMu.Unlock()
	select {
	case e.recoveryWake <- struct{}{}:
	default:
	}
}

func (e *Engine) nextRecovery() (recoveryRequest, bool) {
	e.recoveryMu.Lock()
	defer e.recoveryMu.Unlock()
	for request := range e.recovery {
		delete(e.recovery, request)
		return request, true
	}
	return recoveryRequest{}, false
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func minDuration(left, right time.Duration) time.Duration {
	if left < right {
		return left
	}
	return right
}

func maxDuration(left, right time.Duration) time.Duration {
	if left > right {
		return left
	}
	return right
}

func textPointer(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func errorPointer(err error) *string {
	if err == nil {
		return nil
	}
	message := errtext.Format(err)
	return &message
}
