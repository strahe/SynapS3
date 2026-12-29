package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synapse-go/pdp"
)

type retirementEvidenceTerminator struct {
	observingRetirementTerminator
	verifyErr      error
	endedAtCheck   bool
	revertWallet   bool
	directErr      error
	directCalls    int
	directTarget   synapse.TerminationTarget
	observeStarted chan struct{}
	walletStarted  chan struct{}
}

func (r *retirementEvidenceTerminator) VerifyTerminationTarget(context.Context, synapse.TerminationTarget) (*synapse.TerminationResult, error) {
	if r.endedAtCheck {
		return &synapse.TerminationResult{EndEpoch: new(int64(84))}, nil
	}
	return nil, r.verifyErr
}

func (r *retirementEvidenceTerminator) ObserveTermination(ctx context.Context, target synapse.TerminationTarget, known synapse.TerminationResult) (*synapse.TerminationResult, bool, error) {
	if r.observeStarted != nil {
		close(r.observeStarted)
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	return r.observingRetirementTerminator.ObserveTermination(ctx, target, known)
}

func (r *retirementEvidenceTerminator) TerminateServiceDirect(ctx context.Context, target synapse.TerminationTarget, hooks synapse.TerminationHooks) (*synapse.TerminationResult, error) {
	r.directCalls++
	r.directTarget = target
	if r.walletStarted != nil {
		close(r.walletStarted)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if r.directErr != nil {
		return nil, r.directErr
	}
	return &synapse.TerminationResult{TxHash: "0xdirect"}, hooks.OnSubmitted("0xdirect")
}

func (r *retirementEvidenceTerminator) ObserveTerminationDirect(_ context.Context, _ synapse.TerminationTarget, known synapse.TerminationResult) (*synapse.TerminationResult, bool, error) {
	if known.TxHash == "" {
		return nil, false, nil
	}
	if known.TxHash != "0xdirect" {
		return nil, false, errors.New("missing wallet transaction")
	}
	if r.revertWallet {
		return &synapse.TerminationResult{TxHash: known.TxHash, ConfirmedTxHash: known.TxHash, ReceiptStatus: new(uint64(0))}, false, synapse.ErrTerminationTransactionFailed
	}
	return &synapse.TerminationResult{TxHash: known.TxHash, ConfirmedTxHash: known.TxHash, ReceiptStatus: new(uint64(1)), EndEpoch: new(int64(84))}, false, nil
}

func (r *retirementEvidenceTerminator) checkCalls(t *testing.T, relay int64, direct int) {
	t.Helper()
	if r.calls.Load() != relay || r.directCalls != direct {
		t.Fatalf("relay requests=%d wallet calls=%d, want %d and %d", r.calls.Load(), r.directCalls, relay, direct)
	}
}

func retirementAttempts(t *testing.T, runtime handlerTestRuntime, replacementID int64, count int) []storagereplacement.TerminationAttempt {
	t.Helper()
	attempts, err := runtime.repos.Replacements.ListTerminationAttempts(t.Context(), []int64{replacementID})
	if err != nil || len(attempts) != count {
		t.Fatalf("termination attempts = %#v err=%v, want %d", attempts, err, count)
	}
	return attempts
}

type unavailableRetirementBinding struct {
	repository.StorageContentRepository
}

func (unavailableRetirementBinding) AuthorizeDataSetRetirementTask(context.Context, int64, int64, int64) (*model.StorageDataSet, error) {
	return nil, errors.New("binding lookup unavailable")
}

func TestRetirementRecoveryBeforeFirstObservation(t *testing.T) {
	for _, failure := range []string{"binding lookup", "signing identity"} {
		t.Run(failure, func(t *testing.T) {
			term := &retirementEvidenceTerminator{}
			term.observeErr = synapse.ErrTerminationRequestAbsent
			term.result = &synapse.TerminationResult{EndEpoch: new(int64(84))}
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, epochs: testEpochReader{epoch: 90}, retireOnly: true})
			replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
			if failure == "binding lookup" {
				contents := runtime.repos.Contents
				runtime.repos.Contents = unavailableRetirementBinding{contents}
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				runtime.repos.Contents = contents
			} else {
				original := term.ContextIdentity()
				term.identity = original
				term.identity.ChainID++
				failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
				term.identity = original
				if storagereplacement.RetirementRetryWarning(failed) == "" {
					t.Fatal("retry can submit a first request without a fee warning")
				}
				var err error
				row, err = runtime.service.Retry(t.Context(), failed.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			if term.observations.Load() != 0 {
				t.Fatal("queried provider before local checks passed")
			}
			term.checkCalls(t, 0, 0)
			retirementAttempts(t, runtime, replacement.ID, 0)
			runStorageTaskClaims(t, runtime, row, model.TaskStatusPending, 2)
			term.checkCalls(t, 1, 0)
			retirementAttempts(t, runtime, replacement.ID, 1)
		})
	}
}

func TestRetirementEmptyLegacyRecoveryStillObservesRelay(t *testing.T) {
	term := &retirementEvidenceTerminator{}
	term.observeErr = synapse.ErrTerminationRelayUnavailable
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true})
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET input_json = input_json - 'checkpoint_before_observation',
		resume_mode = 'recover' WHERE id = ?`, row.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	row = runStorageTaskClaims(t, runtime, row, model.TaskStatusPending, 2)
	if row.ResumeMode != model.TaskResumeModeRecover || term.observations.Load() != 2 {
		t.Fatalf("legacy relay history was discarded: %s", describeTask(row))
	}
	term.checkCalls(t, 0, 0)
	retirementAttempts(t, runtime, replacement.ID, 0)
}

func TestRetirementQueuedBeforeAnyLocalRequest(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lateHash bool
	}{
		{name: "provider leaves registry and retry temporarily loses chain access"},
		{name: "provider reports no request then supplies a hash", lateHash: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminator := &retirementEvidenceTerminator{}
			terminator.pending = true
			budget := 2
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
			replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			var checkpoint struct {
				storagepipeline.ExecutionIdentity
				storagereplacement.RetirementEvidence
			}
			if err := json.Unmarshal(row.Checkpoint, &checkpoint); err != nil || !checkpoint.Complete() || !checkpoint.UnresolvedRelay() || checkpoint.Sends != 0 ||
				checkpoint.AttemptNo != 0 || !checkpoint.AttemptedAt.IsZero() || row.ResumeMode != model.TaskResumeModeRecover {
				t.Fatalf("queued request recorded as a send or missing its identity: checkpoint=%s err=%v", row.Checkpoint, err)
			}
			terminator.pending = false
			terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			if tc.lateHash {
				terminator.observeErr = errors.Join(synapse.ErrTerminationRequestAbsent, &pdp.HTTPError{StatusCode: 404})
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
			if derefTaskField(failed.FailureReason) != "attempts_exhausted" || terminator.observations.Load() < 2 {
				t.Fatalf("queued request did not exhaust observations: %s", describeTask(failed))
			}
			next, err := runtime.service.Retry(t.Context(), failed.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.lateHash {
				terminator.observeErr = retirementRPCDiagnosticError{}
				next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
				if next.ResumeMode != model.TaskResumeModeRecover {
					t.Fatalf("chain read failure allowed direct execution: %s", describeTask(next))
				}
				terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			}
			next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
			terminator.checkCalls(t, 0, 0)
			retirementAttempts(t, runtime, replacement.ID, 0)
			if next.ResumeMode != model.TaskResumeModeExecute {
				t.Fatalf("manual retry did not recheck the unresolved request: %s", describeTask(next))
			}
			if tc.lateHash {
				terminator.observeErr = nil
				terminator.pending = true
				terminator.observed = &synapse.TerminationResult{TxHash: "0xlate"}
			}
			next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
			attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
			wantDirect := 1
			if tc.lateHash {
				wantDirect = 0
				if attempt.TaskID != nil || attempt.AttemptedAt != nil || derefTaskField(attempt.TxHash) != "0xlate" {
					t.Fatalf("late provider transaction attributed to a local task: %#v", attempt)
				}
				terminator.pending = false
				terminator.observed = &synapse.TerminationResult{EndEpoch: new(int64(84))}
			} else if attempt.AttemptNo != 1 || attempt.TaskID == nil || *attempt.TaskID != next.ID || attempt.AttemptedAt == nil || derefTaskField(attempt.TxHash) != "0xdirect" {
				t.Fatalf("first wallet transaction lost its admission: %#v", attempt)
			}
			runStorageTaskClaims(t, runtime, next, model.TaskStatusCompleted, 2)
			terminator.checkCalls(t, 0, wantDirect)
		})
	}
}

func TestRetirementInterruptedBeforeRecordingOutcome(t *testing.T) {
	for _, tc := range []struct {
		name        string
		walletCalls int
	}{
		{name: "provider observation"},
		{name: "wallet submission", walletCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			terminator := &retirementEvidenceTerminator{}
			terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			if tc.walletCalls == 0 {
				terminator.observeStarted = started
			} else {
				terminator.walletStarted = started
			}
			budget := 1
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, retireOnly: true, maxAttempts: &budget})
			replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
			cancel, done := runHandlerEngine(t, runtime)
			select {
			case <-started:
			case <-time.After(testwait.Timeout):
				t.Fatal("retirement did not start")
			}
			inFlight, err := runtime.repos.Tasks.GetByID(t.Context(), row.ID)
			if err != nil || inFlight == nil || len(inFlight.Checkpoint) == 0 {
				t.Fatalf("missing recovery checkpoint while retirement was in progress: %#v err=%v", inFlight, err)
			}
			retirementAttempts(t, runtime, replacement.ID, tc.walletCalls)
			stopHandlerEngine(t, cancel, done)
			terminator.observeStarted, terminator.walletStarted = nil, nil
			if _, err := runtime.db.NewRaw("UPDATE tasks SET lease_until = ? WHERE id = ?", time.Now().Add(-time.Second), row.ID).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
			if tc.walletCalls == 1 {
				next, err := runtime.service.Retry(t.Context(), failed.ID)
				if err != nil {
					t.Fatal(err)
				}
				runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
			}
			terminator.checkCalls(t, 0, tc.walletCalls)
			retirementAttempts(t, runtime, replacement.ID, tc.walletCalls)
		})
	}
}

func TestRetirementAutomaticDirectSubmissionRequiresMatchingTargetAndMissingRelay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		verifyErr error
	}{
		{name: "no registered service"},
		{name: "target changes before submission", verifyErr: synapse.ErrTerminationTargetMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminator := &retirementEvidenceTerminator{verifyErr: tc.verifyErr}
			terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true})
			replacement, row := seedAbandonedTargetRetirement(t, runtime, storedObjectSequence.Add(1))
			if tc.verifyErr != nil {
				failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
				if derefTaskField(failed.FailureReason) != "termination_target_mismatch" {
					t.Fatalf("unexpected target failure: %s", describeTask(failed))
				}
				terminator.checkCalls(t, 0, 0)
				retirementAttempts(t, runtime, replacement.ID, 0)
				return
			}
			runStorageTaskClaims(t, runtime, row, model.TaskStatusCompleted, 3)
			terminator.checkCalls(t, 0, 1)
			binding, err := runtime.repos.Contents.GetDataSetBindingByID(t.Context(), replacement.TargetDataSetID)
			if err != nil || binding == nil || binding.DataSetID == nil || binding.ClientDataSetID == nil {
				t.Fatalf("missing abandoned binding: %#v err=%v", binding, err)
			}
			target := terminator.directTarget
			if !target.DataSetID.Equal(binding.DataSetID.SDK()) || !target.ProviderID.Equal(binding.ProviderID.SDK()) || !target.ClientDataSetID.Equal(binding.ClientDataSetID.SDK()) {
				t.Fatalf("direct submission used target %#v, want abandoned binding %#v", target, binding)
			}
			attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
			if attempt.TaskID == nil || *attempt.TaskID != row.ID || derefTaskField(attempt.TxHash) != "0xdirect" || attempt.ReceiptStatus == nil || *attempt.ReceiptStatus != 1 {
				t.Fatalf("direct submission was not confirmed: %#v", attempt)
			}
		})
	}
}

func TestRetirementUnsentWalletRequestPreservesRelay(t *testing.T) {
	for _, tc := range []struct {
		name     string
		requests int64
	}{
		{name: "queued before local request"},
		{name: "relay dial failed after rate limiting", requests: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminator := &retirementEvidenceTerminator{directErr: errors.Join(synapse.ErrTerminationNotSent, errors.New("gas estimation failed"))}
			budget := 2
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
			replacement, row := seedAbandonedTargetRetirement(t, runtime, storedObjectSequence.Add(1))
			if tc.requests == 0 {
				terminator.pending = true
			} else {
				terminator.observeErr = &pdp.HTTPError{StatusCode: 429, RetryAfter: handlerTestPollInterval}
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				terminator.checkCalls(t, 0, 0)
				terminator.observeErr = synapse.ErrTerminationRequestAbsent
				terminator.err = errors.Join(synapse.ErrTerminationTransactionNotSent, &net.OpError{Op: "dial", Err: errors.New("connection refused")})
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			terminator.pending = false
			terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
			terminator.checkCalls(t, tc.requests, 0)
			before := retirementAttempts(t, runtime, replacement.ID, int(tc.requests))
			next, err := runtime.service.Retry(t.Context(), failed.ID)
			if err != nil {
				t.Fatal(err)
			}
			next = runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
			terminator.checkCalls(t, tc.requests, 1)
			terminator.observeErr = synapse.ErrTerminationRequestAbsent
			next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
			terminator.checkCalls(t, tc.requests, 1)
			if tc.requests == 1 {
				attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
				if attempt.UnsentAt != nil || attempt.TaskID == nil || *attempt.TaskID != failed.ID ||
					attempt.AttemptedAt == nil || before[0].AttemptedAt == nil || !attempt.AttemptedAt.Equal(*before[0].AttemptedAt) {
					t.Fatalf("unsent wallet request changed the original relay from %#v to %#v", before[0], attempt)
				}
			}
			terminator.observeErr = nil
			terminator.observed = &synapse.TerminationResult{TxHash: "0xlate"}
			terminator.pending = true
			next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
			attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
			if attempt.AttemptNo != 1 || derefTaskField(attempt.TxHash) != "0xlate" || attempt.UnsentAt != nil ||
				(tc.requests == 0 && (attempt.AttemptedAt != nil || attempt.TaskID != nil)) {
				t.Fatalf("late relay lost its original attribution: %#v", attempt)
			}
			terminator.observed = &synapse.TerminationResult{EndEpoch: new(int64(84))}
			terminator.pending = false
			runStorageTaskClaims(t, runtime, next, model.TaskStatusCompleted, 2)
			terminator.checkCalls(t, tc.requests, 1)
		})
	}
}

func TestRetirementEndsBetweenObservationAndAdmission(t *testing.T) {
	terminator := &retirementEvidenceTerminator{endedAtCheck: true}
	terminator.observeErr = synapse.ErrTerminationRelayUnavailable
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true})
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	runStorageTaskClaims(t, runtime, row, model.TaskStatusCompleted, 2)
	terminator.checkCalls(t, 0, 0)
	retirementAttempts(t, runtime, replacement.ID, 0)
}

type relayCompletedDuringTakeover struct {
	retirementEvidenceTerminator
	ended *synapse.TerminationResult
}

func (r *relayCompletedDuringTakeover) TerminateServiceDirect(_ context.Context, _ synapse.TerminationTarget, hooks synapse.TerminationHooks) (*synapse.TerminationResult, error) {
	if !hooks.PriorRelay {
		return nil, errors.New("wallet takeover lost the pending relay")
	}
	return r.ended, nil
}

func TestRetirementRelayEndsDuringWalletTakeover(t *testing.T) {
	for name, published := range map[string]bool{"epoch only": false, "with receipt": true} {
		t.Run(name, func(t *testing.T) {
			term := &relayCompletedDuringTakeover{ended: &synapse.TerminationResult{AlreadyEnded: true, EndEpoch: new(int64(84))}}
			term.err = synapse.ErrTerminationTransactionNotSent
			if published {
				term.ended.TxHash, term.ended.ConfirmedTxHash, term.ended.ReceiptStatus = "0xrelay", "0xmined", new(uint64(1))
			}
			budget := 1
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
			replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			before := retirementAttempts(t, runtime, replacement.ID, 1)[0]
			failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
			next := retryRetirement(t, runtime, failed)
			runStorageTaskClaims(t, runtime, next, model.TaskStatusCompleted, 3)
			after := retirementAttempts(t, runtime, replacement.ID, 1)[0]
			if after.TaskID == nil || *after.TaskID != row.ID || after.AttemptedAt == nil || before.AttemptedAt == nil || !after.AttemptedAt.Equal(*before.AttemptedAt) || after.UnsentAt != nil {
				t.Fatalf("lost relay ownership: before=%#v after=%#v", before, after)
			}
			if !published {
				if after.TxHash != nil || after.ConfirmedTxHash != nil || after.ReceiptStatus != nil {
					t.Fatalf("unexpected transaction evidence: %#v", after)
				}
				return
			}
			if derefTaskField(after.TxHash) != term.ended.TxHash || derefTaskField(after.ConfirmedTxHash) != term.ended.ConfirmedTxHash ||
				after.ReceiptStatus == nil || *after.ReceiptStatus != 1 {
				t.Fatalf("lost late relay receipt: %#v", after)
			}
		})
	}
}

func TestRetirementRevertedWalletDoesNotReplaceLateRelay(t *testing.T) {
	terminator := &retirementEvidenceTerminator{revertWallet: true}
	terminator.pending = true
	budget := 1
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
	next, err := runtime.service.Retry(t.Context(), failed.ID)
	if err != nil {
		t.Fatal(err)
	}
	failed = runStorageTaskClaims(t, runtime, next, model.TaskStatusFailed, 3)
	if derefTaskField(failed.FailureReason) != "termination_confirmation_failed" || !strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") {
		t.Fatalf("lost original relay risk: %s", describeTask(failed))
	}
	next, err = runtime.service.Retry(t.Context(), failed.ID)
	if err != nil {
		t.Fatal(err)
	}
	next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	terminator.observed = &synapse.TerminationResult{TxHash: "0xlate"}
	next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	terminator.checkCalls(t, 0, 1)
	attempts := retirementAttempts(t, runtime, replacement.ID, 2)
	if attempts[0].ReceiptStatus == nil || *attempts[0].ReceiptStatus != 0 || derefTaskField(attempts[0].TxHash) != "0xdirect" || attempts[1].TaskID != nil || derefTaskField(attempts[1].TxHash) != "0xlate" {
		t.Fatalf("wallet and provider receipts were not separated: %#v", attempts)
	}
	terminator.observed = &synapse.TerminationResult{EndEpoch: new(int64(84))}
	runStorageTaskClaims(t, runtime, next, model.TaskStatusCompleted, 2)
	terminator.checkCalls(t, 0, 1)
}

func TestRetirementInterruptedDuringAuthorizedRecheck(t *testing.T) {
	for _, local := range []bool{false, true} {
		terminator := &retirementEvidenceTerminator{}
		terminator.pending = !local
		budget := 1
		runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
		replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
		row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
		failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
		next, err := runtime.service.Retry(t.Context(), failed.ID)
		if err != nil {
			t.Fatal(err)
		}
		var checkpoint map[string]any
		if err := json.Unmarshal(next.Checkpoint, &checkpoint); err != nil {
			t.Fatal(err)
		}
		checkpoint["checking_relay"] = true
		raw, err := json.Marshal(checkpoint)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = runtime.db.NewRaw("UPDATE tasks SET checkpoint_json = ? WHERE id = ?", json.RawMessage(raw), next.ID).Exec(t.Context()); err != nil {
			t.Fatal(err)
		}
		terminator.pending = false
		terminator.observeErr = synapse.ErrTerminationRelayUnavailable
		next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
		if next.ResumeMode != model.TaskResumeModeRecover {
			t.Fatalf("interrupted verification authorized a send: %s", describeTask(next))
		}
		terminator.observeErr = nil
		terminator.observed = &synapse.TerminationResult{TxHash: "0xlate", EndEpoch: new(int64(84))}
		runStorageTaskClaims(t, runtime, next, model.TaskStatusCompleted, 2)
		attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
		if derefTaskField(attempt.TxHash) != "0xlate" || terminator.directCalls != 0 || (attempt.TaskID != nil) != local {
			t.Fatalf("lost relay after interrupted recheck: local=%t attempt=%#v", local, attempt)
		}
	}
}
