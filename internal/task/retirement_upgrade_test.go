package task_test

import (
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
)

func retryRetirement(t *testing.T, runtime handlerTestRuntime, failed *model.Task) *model.Task {
	t.Helper()
	next, err := runtime.service.Retry(t.Context(), failed.ID)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func TestRetirementUpgradeUnsentWallet(t *testing.T) {
	for _, tc := range []struct {
		name               string
		manual, released   bool
		retryBeforeUpgrade bool
		missingAttemptNo   bool
		ledgerOffset       time.Duration
	}{
		{name: "resume and accept a late relay hash", released: true},
		{name: "manual retry must exhaust observation before paying", manual: true, released: true},
		{name: "retry already queued with its predecessor's checkpoint", manual: true, released: true, retryBeforeUpgrade: true},
		{name: "checkpoint without a ledger release"},
		{name: "release without a checkpoint attempt number", released: true, missingAttemptNo: true},
		{name: "release for a different admission", released: true, ledgerOffset: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			terminator := &retirementEvidenceTerminator{}
			terminator.err = synapse.ErrTerminationTransactionNotSent
			budget := 1
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &budget})
			replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			failed := exhaustRetirementObservationWindows(t, runtime, row, budget)
			row = retryRetirement(t, runtime, failed)
			setLegacyUnsentWallet(t, runtime, row, tc.released, tc.ledgerOffset)
			if tc.missingAttemptNo {
				if _, err := runtime.db.NewRaw("UPDATE tasks SET checkpoint_json = checkpoint_json - 'attempt_no' WHERE id = ?", row.ID).Exec(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if tc.manual {
				if _, err := runtime.db.NewRaw(`UPDATE tasks SET status = 'failed', failure_reason = 'attempts_exhausted', finished_at = now() WHERE id = ?`, row.ID).Exec(ctx); err != nil {
					t.Fatal(err)
				}
				row = retryRetirement(t, runtime, row)
				if tc.retryBeforeUpgrade {
					if _, err := runtime.db.NewRaw(`UPDATE tasks AS successor SET checkpoint_json = predecessor.checkpoint_json
						FROM tasks AS predecessor WHERE predecessor.id = successor.retry_of_task_id AND successor.id = ?`, row.ID).Exec(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := terminator.observations.Load()
			terminator.observeErr = synapse.ErrTerminationRelayUnavailable
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			terminator.checkCalls(t, 1, 0)
			wantRelay := tc.released && !tc.missingAttemptNo && tc.ledgerOffset == 0
			if (terminator.observations.Load() > before) != wantRelay || row.ResumeMode != model.TaskResumeModeRecover {
				t.Fatalf("unexpected recovery after wallet preparation: %s checkpoint=%s", describeTask(row), row.Checkpoint)
			}
			if !tc.manual && wantRelay {
				terminator.observeErr = nil
				terminator.observed = &synapse.TerminationResult{TxHash: "0xlate"}
				runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
				if derefTaskField(attempt.TxHash) != "0xlate" || attempt.UnsentAt != nil || attempt.TaskID != nil {
					t.Fatalf("late transaction attributed to an unsent wallet request: %#v", attempt)
				}
				terminator.checkCalls(t, 1, 0)
				return
			}
			failed = exhaustRetirementObservationWindows(t, runtime, row, budget)
			if strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") != wantRelay {
				t.Fatalf("unexpected retry warning for %s", failed.Checkpoint)
			}
			next := retryRetirement(t, runtime, failed)
			runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
			wantDirect := 1
			if !wantRelay {
				wantDirect = 0
			}
			terminator.checkCalls(t, 1, wantDirect)
		})
	}
}

func setLegacyUnsentWallet(t *testing.T, runtime handlerTestRuntime, row *model.Task, released bool, ledgerOffset time.Duration) {
	t.Helper()
	ctx := t.Context()
	input, err := storagereplacement.ParseRetireInput(row)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond).Add(789 * time.Nanosecond)
	if _, err := runtime.repos.Replacements.BeginTerminationAttempt(ctx, repository.BeginTerminationAttemptInput{
		ReplacementID: input.ReplacementID, DataSetID: input.DataSetID, Generation: input.Generation,
		Role: storagereplacement.TerminationRoleSource, TaskID: row.ID, AttemptNo: 1, PreviousAttemptNo: 1,
		AttemptedAt: at.Add(ledgerOffset), ResumeUnresolved: true,
	}); err != nil {
		t.Fatal(err)
	}
	if released {
		if err := runtime.repos.Replacements.RecordTerminationUnsent(ctx, repository.RecordTerminationEvidenceInput{
			ReplacementID: input.ReplacementID, DataSetID: input.DataSetID, Generation: input.Generation,
			Role: storagereplacement.TerminationRoleSource, TaskID: row.ID, AttemptNo: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET input_json = input_json - 'checkpoint_before_observation', resume_mode = 'execute',
		checkpoint_json = jsonb_build_object('identity', checkpoint_json->'identity', 'pdp_verifier', checkpoint_json->'pdp_verifier',
			'attempt_no', 1, 'attempted_at', ?::text, 'sends', 2, 'unsent', true, 'retry_unresolved_relay', true)
		WHERE id = ?`, at.Format(time.RFC3339Nano), row.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
}

func seedRetriedRevertedRelay(t *testing.T, runtime handlerTestRuntime, terminator *retirementEvidenceTerminator) (*storagereplacement.Replacement, *model.Task) {
	t.Helper()
	terminator.result = &synapse.TerminationResult{TxHash: "0xrelay"}
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	terminator.observed = &synapse.TerminationResult{TxHash: "0xrelay", ConfirmedTxHash: "0xmined", ReceiptStatus: new(uint64(0))}
	terminator.observeErr = synapse.ErrTerminationTransactionFailed
	failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
	return replacement, retryRetirement(t, runtime, failed)
}

func setLegacyRetirementHistory(t *testing.T, runtime handlerTestRuntime, row *model.Task) {
	t.Helper()
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET input_json = input_json - 'checkpoint_before_observation',
		checkpoint_json = checkpoint_json - 'evidence_version' - 'direct' - 'relay_pending'
		WHERE type = ? AND subject_key = ?`, row.Type, row.SubjectKey).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRetirementUpgradeUnsentWalletAfterRevert(t *testing.T) {
	for _, tc := range []struct {
		name               string
		attempt, budget    int
		retryBeforeUpgrade bool
		prepareAgain       bool
		late               bool
		missingEvidence    string
	}{
		{name: "resume after a reverted relay", attempt: 2, budget: 2},
		{name: "repeated preparation reuses the attempt", attempt: 2, budget: 3, prepareAgain: true},
		{name: "retry queued before upgrade", attempt: 2, budget: 1, retryBeforeUpgrade: true, late: true},
		{name: "retry after upgrade follows two reverts", attempt: 3, budget: 1, late: true},
		{name: "first request may also have used the wallet", attempt: 2, budget: 1, missingEvidence: "relay_only"},
		{name: "preceding wallet task lacks its receipt", attempt: 3, budget: 1, missingEvidence: "receipt_status"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminator := &retirementEvidenceTerminator{revertWallet: true}
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true, maxAttempts: &tc.budget})
			replacement, row := seedRetriedRevertedRelay(t, runtime, terminator)
			if tc.attempt == 3 {
				failed := runStorageTaskClaims(t, runtime, row, model.TaskStatusFailed, 3)
				row = retryRetirement(t, runtime, failed)
			}
			terminator.directErr = synapse.ErrTerminationNotSent
			row = stepTask(t, runtime, row, 2)
			walletCalls := tc.attempt - 1
			if tc.prepareAgain {
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				walletCalls++
			}
			terminator.checkCalls(t, 1, walletCalls)
			last := retirementAttempts(t, runtime, replacement.ID, tc.attempt)[tc.attempt-1]
			if last.TaskID == nil || *last.TaskID != row.ID || last.UnsentAt == nil {
				t.Fatalf("wallet preparation did not release its admission: %#v", last)
			}
			if tc.retryBeforeUpgrade {
				row = retryRetirement(t, runtime, row)
			}
			setLegacyRetirementHistory(t, runtime, row)
			if tc.missingEvidence != "" {
				if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = checkpoint_json - ?::text
					WHERE id = (SELECT retry_of_task_id FROM tasks WHERE id = ?)`, tc.missingEvidence, row.ID).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if row.Status == model.TaskStatusFailed {
				row = retryRetirement(t, runtime, row)
			}

			before := terminator.observations.Load()
			terminator.directErr, terminator.observeErr = nil, nil
			terminator.observed = &synapse.TerminationResult{TxHash: "0xrelay"}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			terminator.checkCalls(t, 1, walletCalls)
			if row.ResumeMode != model.TaskResumeModeRecover || (tc.missingEvidence == "" && terminator.observations.Load() == before) {
				t.Fatalf("unexpected recovery after wallet release: %s checkpoint=%s", describeTask(row), row.Checkpoint)
			}
			terminator.observed = &synapse.TerminationResult{ConfirmedTxHash: "0xmined"}
			failed := exhaustRetirementObservationWindows(t, runtime, row, tc.budget)
			attempts := retirementAttempts(t, runtime, replacement.ID, tc.attempt)
			last = attempts[tc.attempt-1]
			if derefTaskField(attempts[0].TxHash) != "0xrelay" || derefTaskField(attempts[0].ConfirmedTxHash) != "0xmined" ||
				last.UnsentAt == nil || last.TxHash != nil || last.ConfirmedTxHash != nil {
				t.Fatalf("replayed relay changed termination history: %#v", attempts)
			}

			warning := storagereplacement.RetirementRetryWarning(failed)
			row = retryRetirement(t, runtime, failed)
			if tc.missingEvidence != "" {
				if warning != "" {
					t.Fatalf("missing evidence enabled a paid retry: %s", warning)
				}
				row = runStorageTaskClaims(t, runtime, row, model.TaskStatusPending, 2)
				terminator.checkCalls(t, 1, walletCalls)
				if row.ResumeMode != model.TaskResumeModeRecover {
					t.Fatalf("missing evidence authorized a new send: %s", describeTask(row))
				}
				return
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			if !strings.Contains(warning, "provider") || row.ResumeMode != model.TaskResumeModeExecute {
				t.Fatalf("retry did not authorize the wallet: warning=%q %s", warning, describeTask(row))
			}
			if tc.late {
				terminator.observed = &synapse.TerminationResult{TxHash: "0xlate"}
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			last = retirementAttempts(t, runtime, replacement.ID, tc.attempt)[tc.attempt-1]
			if tc.late {
				if last.TaskID != nil || last.AttemptedAt != nil || last.UnsentAt != nil || derefTaskField(last.TxHash) != "0xlate" {
					t.Fatalf("late relay attributed to the unsent wallet request: %#v", last)
				}
			} else {
				walletCalls++
				if last.TaskID == nil || *last.TaskID != row.ID || derefTaskField(last.TxHash) != "0xdirect" {
					t.Fatalf("authorized retry did not reuse the released attempt: %#v", last)
				}
				terminator.revertWallet = false
				runStorageTaskClaims(t, runtime, row, model.TaskStatusCompleted, 2)
			}
			terminator.checkCalls(t, 1, walletCalls)
		})
	}
}

func TestRetirementUpgradeRechecksRevertedRelay(t *testing.T) {
	terminator := &retirementEvidenceTerminator{revertWallet: true}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: terminator, epochs: testEpochReader{epoch: 90}, retireOnly: true})
	replacement, row := seedRetriedRevertedRelay(t, runtime, terminator)
	failed := runStorageTaskClaims(t, runtime, row, model.TaskStatusFailed, 3)
	terminator.checkCalls(t, 1, 1)
	setLegacyRetirementHistory(t, runtime, failed)
	next := retryRetirement(t, runtime, failed)
	terminator.observeErr = nil
	terminator.observed = &synapse.TerminationResult{TxHash: "0xrelay"}
	before := terminator.observations.Load()
	next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	if terminator.observations.Load() == before || next.ResumeMode != model.TaskResumeModeExecute {
		t.Fatalf("old provider transaction was not reconciled: %s", describeTask(next))
	}
	terminator.checkCalls(t, 1, 1)
	retirementAttempts(t, runtime, replacement.ID, 2)
	terminator.observed = &synapse.TerminationResult{ConfirmedTxHash: "0xmined"}
	terminator.directErr = synapse.ErrTerminationNotSent
	next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	terminator.checkCalls(t, 1, 2)
	before = terminator.observations.Load()
	terminator.observed = &synapse.TerminationResult{TxHash: "0xrelay"}
	next = runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
	if terminator.observations.Load() == before || next.ResumeMode != model.TaskResumeModeRecover {
		t.Fatalf("replayed relay did not stay under observation: %s", describeTask(next))
	}
	terminator.checkCalls(t, 1, 2)
	attempts := retirementAttempts(t, runtime, replacement.ID, 3)
	if derefTaskField(attempts[0].TxHash) != "0xrelay" || derefTaskField(attempts[1].TxHash) != "0xdirect" ||
		attempts[2].TaskID == nil || *attempts[2].TaskID != next.ID || attempts[2].TxHash != nil || attempts[2].UnsentAt == nil {
		t.Fatalf("replayed relay changed termination history: %#v", attempts)
	}
}
