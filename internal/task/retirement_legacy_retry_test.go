package task_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
)

type legacyRetryTerminator struct{ retirementEvidenceTerminator }

func (r *legacyRetryTerminator) ObserveTerminationDirect(ctx context.Context, target synapse.TerminationTarget, known synapse.TerminationResult) (*synapse.TerminationResult, bool, error) {
	if known.TxHash == "0xfirst" {
		return &known, true, synapse.ErrTerminationTransactionFailed
	}
	return r.retirementEvidenceTerminator.ObserveTerminationDirect(ctx, target, known)
}

func seedLegacyFirstRevert(t *testing.T, runtime handlerTestRuntime, term *legacyRetryTerminator, history string) (int64, *model.Task) {
	t.Helper()
	term.result = &synapse.TerminationResult{TxHash: "0xfirst"}
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	term.observed = &synapse.TerminationResult{TxHash: "0xfirst", ConfirmedTxHash: "0xmined", ReceiptStatus: new(uint64(0))}
	term.observeErr = synapse.ErrTerminationTransactionFailed
	failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
	setLegacyRetirementHistory(t, runtime, failed)
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = (checkpoint_json - 'relay_only') || ?::jsonb WHERE id = ?`, history, failed.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	failed, err := runtime.repos.Tasks.GetByID(t.Context(), failed.ID)
	if err != nil {
		t.Fatal(err)
	}
	return replacement.ID, failed
}

func TestRetirementLegacyRetryAfterPossibleWalletFallback(t *testing.T) {
	term := &legacyRetryTerminator{}
	budget := 1
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true, maxAttempts: &budget})
	id, failed := seedLegacyFirstRevert(t, runtime, term, `{"sends":1}`)
	for range 2 {
		if warning := storagereplacement.RetirementRetryWarning(failed); warning != "" {
			t.Fatalf("unresolved wallet transaction allowed a paid retry: %s", warning)
		}
		next := retryRetirement(t, runtime, failed)
		next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
		failed = exhaustRetirementObservationWindows(t, runtime, next, budget)
		term.checkCalls(t, 1, 0)
		retirementAttempts(t, runtime, id, 1)
	}
}

func TestRetirementLegacyRetryAfterWalletTakeover(t *testing.T) {
	term := &legacyRetryTerminator{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true})
	id, failed := seedLegacyFirstRevert(t, runtime, term, `{"sends":2,"retry_unresolved_relay":true}`)
	term.observed, term.observeErr = nil, nil
	if !strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") {
		t.Fatal("wallet revert lost the outstanding provider request")
	}
	next := retryRetirement(t, runtime, failed)
	next = runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
	term.checkCalls(t, 1, 1)
	attempt := retirementAttempts(t, runtime, id, 2)[1]
	if attempt.TaskID == nil || *attempt.TaskID != next.ID || derefTaskField(attempt.TxHash) != "0xdirect" {
		t.Fatalf("wallet retry missing its own admission: %#v", attempt)
	}
}

func TestRetirementLegacyRetryAfterObservedRevert(t *testing.T) {
	term := &legacyRetryTerminator{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true})
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	term.observed = &synapse.TerminationResult{TxHash: "0xfirst"}
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	term.observed = &synapse.TerminationResult{TxHash: "0xfirst", ConfirmedTxHash: "0xmined", ReceiptStatus: new(uint64(0))}
	term.observeErr = synapse.ErrTerminationTransactionFailed
	failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
	setLegacyRetirementHistory(t, runtime, failed)
	attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
	if attempt.TaskID != nil || attempt.AttemptedAt != nil {
		t.Fatalf("unexpected local admission: %#v", attempt)
	}
	next := retryRetirement(t, runtime, failed)
	runStorageTaskClaims(t, runtime, next, model.TaskStatusPending, 2)
	term.checkCalls(t, 0, 1)
	retirementAttempts(t, runtime, replacement.ID, 2)
}

func TestRetirementLegacyRetryCannotClearAnEarlierUnknownWallet(t *testing.T) {
	term := &retirementEvidenceTerminator{revertWallet: true}
	budget := 1
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true, maxAttempts: &budget})
	replacement, row := seedRetriedRevertedRelay(t, runtime, term)
	failed := runStorageTaskClaims(t, runtime, row, model.TaskStatusFailed, 3)
	setLegacyRetirementHistory(t, runtime, failed)
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = checkpoint_json - 'relay_only'
		WHERE id = (SELECT retry_of_task_id FROM tasks WHERE id = ?)`, failed.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	term.observed, term.observeErr = nil, nil
	next := runOneStorageTask(t, runtime, retryRetirement(t, runtime, failed), model.TaskStatusPending)
	if next.ResumeMode != model.TaskResumeModeRecover {
		t.Fatalf("later receipt allowed a paid send: %s", describeTask(next))
	}
	failed = exhaustRetirementObservationWindows(t, runtime, next, budget)
	if storagereplacement.RetirementRetryWarning(failed) != "" {
		t.Fatal("observation lost the earlier wallet risk")
	}
	runStorageTaskClaims(t, runtime, retryRetirement(t, runtime, failed), model.TaskStatusPending, 2)
	term.checkCalls(t, 1, 1)
	retirementAttempts(t, runtime, replacement.ID, 2)
}

func TestRetirementLegacyRetryAfterRepeatedRelay(t *testing.T) {
	for _, tc := range []struct{ name, history string }{
		{"relay", `{"sends":2,"relay_only":true}`},
		{"wallet takeover", `{"sends":3,"retry_unresolved_relay":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRepeatedRelayRetry(t, tc.history)
		})
	}
}

func TestRetirementLegacyRelayCanLearnTheConfirmedHash(t *testing.T) {
	term := &retirementEvidenceTerminator{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true})
	term.result = &synapse.TerminationResult{TxHash: "0xoriginal"}
	replacement, row := seedSourceRetirement(t, runtime, storedObjectSequence.Add(1))
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	setLegacyRetirementHistory(t, runtime, row)
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = checkpoint_json || '{"sends":2}'::jsonb WHERE id = ?`, row.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	term.observed = &synapse.TerminationResult{TxHash: "0xoriginal", ConfirmedTxHash: "0xconfirmed", ReceiptStatus: new(uint64(0))}
	term.observeErr = synapse.ErrTerminationTransactionFailed
	failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
	attempt := retirementAttempts(t, runtime, replacement.ID, 1)[0]
	if derefTaskField(attempt.ConfirmedTxHash) != "0xconfirmed" || !strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") {
		t.Fatalf("replacement receipt or earlier relay was lost: %#v", attempt)
	}
	term.checkCalls(t, 1, 0)
}

func checkRepeatedRelayRetry(t *testing.T, history string) {
	t.Helper()
	term := &legacyRetryTerminator{}
	term.revertWallet = true
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{terminator: term, retireOnly: true})
	id, failed := seedLegacyFirstRevert(t, runtime, term, history)
	term.observed, term.observeErr = &synapse.TerminationResult{TxHash: "0xfirst"}, nil
	if !strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") {
		t.Error("latest relay revert lost the risk of an earlier relay")
	}
	next := retryRetirement(t, runtime, failed)
	var checkpoint storagereplacement.RetirementEvidence
	if err := json.Unmarshal(next.Checkpoint, &checkpoint); err != nil || !checkpoint.OtherRelayPending {
		t.Fatalf("earlier relay was lost at handover: %s", next.Checkpoint)
	}
	failed = runStorageTaskClaims(t, runtime, next, model.TaskStatusFailed, 3)
	term.checkCalls(t, 1, 1)
	if !strings.Contains(storagereplacement.RetirementRetryWarning(failed), "provider") {
		t.Error("wallet revert lost the risk of an earlier relay")
	}
	term.observed, term.observeErr = nil, nil
	next = retryRetirement(t, runtime, failed)
	next = runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	term.observed = &synapse.TerminationResult{TxHash: "0xlate"}
	term.directErr = context.DeadlineExceeded
	runOneStorageTask(t, runtime, next, model.TaskStatusPending)
	term.checkCalls(t, 1, 1)
	attempts := retirementAttempts(t, runtime, id, 3)
	if derefTaskField(attempts[0].TxHash) != "0xfirst" || derefTaskField(attempts[1].TxHash) != "0xdirect" ||
		attempts[2].TaskID != nil || attempts[2].AttemptedAt != nil || derefTaskField(attempts[2].TxHash) != "0xlate" {
		t.Fatalf("late relay did not retain its own transaction: %#v", attempts)
	}
}
