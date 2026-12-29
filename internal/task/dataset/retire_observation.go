package dataset

import (
	"context"
	"errors"
	"time"

	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

type relayObserver interface {
	ObserveTermination(context.Context, synapse.TerminationTarget, synapse.TerminationResult) (*synapse.TerminationResult, bool, error)
}

type retirementDecision int

const (
	observeOnly retirementDecision = iota
	submitRelay
	directWithoutRelay
	completeRelay
	retryReverted
)

func (c *retirementCheckpoint) restoreHistory(fresh, released bool) error {
	switch c.EvidenceVersion {
	case 0:
		if fresh {
			c.EvidenceVersion = storagereplacement.RetirementEvidenceVersion
		} else {
			c.RestoreLegacyHistory()
		}
	case storagereplacement.RetirementEvidenceVersion:
	default:
		return errors.New("unsupported retirement evidence")
	}
	if c.CheckingRelay {
		// The lost response could have supplied a transaction hash. A retry
		// that was checking before a paid send must return to observation.
		c.RelayPending = true
		c.RelayOnly = c.RelayOnly || !c.Admitted()
		c.RetryUnresolvedRelay = false
		c.RetryFailedTransaction = false
		c.RelayObservationExhausted = false
		c.CheckingRelay = false
	}
	if c.Unsent && !released {
		c.Unsent = false
		c.RelayPending = true
	}
	return nil
}

func terminationIdentityFailure(err error) string {
	switch {
	case errors.Is(err, synapse.ErrServicePaidByAnother):
		return "termination_payer_mismatch"
	case errors.Is(err, synapse.ErrTerminationTargetMismatch):
		return "termination_target_mismatch"
	default:
		return ""
	}
}

func (c *retirementCheckpoint) recordRetryAfter(err error) bool {
	until := synapse.TerminationRetryAt(err)
	if until.IsZero() {
		return false
	}
	c.ProtocolNextObservationAt = until
	return true
}

func (h *RetireHandler) observeRetirement(ctx context.Context, execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, target synapse.TerminationTarget, c *retirementCheckpoint) (retirementDecision, taskengine.Result) {
	save := func() taskengine.Settlement { return retirementEvidenceSettlement(execution, input, abandoned, *c) }
	wait := func(err error) (retirementDecision, taskengine.Result) {
		return observeOnly, h.waitForRetirementEvidence(execution, input, abandoned, *c, err)
	}
	throttled := func() (retirementDecision, taskengine.Result) {
		if c.Pending() && !c.RetryFailedTransaction {
			var diagnostic error
			if c.ObservationDiagnostic != "" {
				diagnostic = errors.New(c.ObservationDiagnostic)
			}
			return wait(diagnostic)
		}
		return observeOnly, taskengine.WaitUntil(model.TaskResumeModeRecover, c.ProtocolNextObservationAt, "provider_confirmation", "Waiting to check data set retirement", save())
	}
	if time.Now().Before(c.ProtocolNextObservationAt) {
		return throttled()
	}
	var observe func(context.Context, synapse.TerminationTarget, synapse.TerminationResult) (*synapse.TerminationResult, bool, error)
	if (c.OtherRelayPending && c.ConfirmedTxHash != "") || (!c.RelayOnly && (c.AttemptNo > 1 || c.Direct && c.Pending())) {
		if observer, ok := h.deps.Terminator.(interface {
			ObserveTerminationDirect(context.Context, synapse.TerminationTarget, synapse.TerminationResult) (*synapse.TerminationResult, bool, error)
		}); ok {
			observe = observer.ObserveTerminationDirect
		}
	} else if observer, ok := h.deps.Terminator.(relayObserver); ok {
		observe = observer.ObserveTermination
	}

	var err error
	if observe != nil {
		// A crash between seeing the queue and recording it must not make the
		// next claim eligible for an automatic wallet transaction.
		if !c.Pending() || (c.UnresolvedRelay() && c.RetryUnresolvedRelay) {
			checking := *c
			checking.CheckingRelay = true
			if err := execution.WriteCheckpoint(ctx, checking); err != nil {
				return observeOnly, retryTask(err, "termination_checkpoint_record_failed")
			}
		}
		var observed *synapse.TerminationResult
		var pending bool
		observed, pending, err = observe(ctx, target, synapse.TerminationResult{
			RelayRequested: c.RelayOnly && c.Pending() && !c.WalletOutcomeUnknown,
			TxHash:         c.TxHash, ConfirmedTxHash: c.ConfirmedTxHash, ReceiptStatus: c.ReceiptStatus,
		})
		if reason := terminationIdentityFailure(err); reason != "" {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, reason, save())
		}
		if c.RelayOnly && c.Unsent && c.AttemptNo > 1 && !c.HasTransaction() {
			var lookupErr error
			observed, lookupErr = h.filterRevertedRelay(ctx, input.ReplacementID, retirementRole(abandoned), observed)
			if errors.Is(lookupErr, synapse.ErrTerminationEvidenceConflict) {
				return observeOnly, stopRetirement(abandoned, input.ReplacementID, lookupErr, "termination_evidence_conflict")
			}
			if lookupErr != nil {
				return observeOnly, retryTask(lookupErr, "termination_observation_failed")
			}
		}
		if !c.Pending() && (pending || (observed != nil && (observed.TxHash != "" || observed.ConfirmedTxHash != ""))) {
			c.RelayOnly, c.RelayPending = true, true
		}
		if mergeErr := mergeRetirementEvidence(c, observed); mergeErr != nil {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, mergeErr, "termination_evidence_conflict")
		}
		if errors.Is(err, synapse.ErrTerminationEvidenceConflict) {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, "termination_evidence_conflict", save())
		}
		if c.HasTransaction() {
			c.RetryUnresolvedRelay = false
		} else if errors.Is(err, synapse.ErrTerminationRequestAbsent) {
			err = nil
		}
		c.ObservationDiagnostic = errtext.Format(err)
		if c.TerminationEpoch != nil {
			return observeOnly, taskengine.Wait(model.TaskResumeModeRecover, "termination_epoch", "Recording data set retirement", save())
		}
		reverted := errors.Is(err, synapse.ErrTerminationTransactionFailed)
		limited := c.recordRetryAfter(err)
		if c.WalletOutcomeUnknown {
			return wait(err)
		}
		if reverted && (!c.RetryFailedTransaction || c.ReceiptStatus == nil || *c.ReceiptStatus != 0 || c.ConfirmedTxHash == "") {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, "termination_confirmation_failed", save())
		}
		if limited {
			return throttled()
		}
		if reverted {
			if ctx.Err() != nil || !synapse.TerminationRecheckComplete(err) {
				return observeOnly, taskengine.Retry(errors.Join(ctx.Err(), err), "termination_observation_failed", save())
			}
			if c.NeedsRelayRecheck() {
				return h.recheckRelay(ctx, execution, input, abandoned, target, c)
			}
			return retryReverted, taskengine.Result{}
		}
	}

	unregistered := errors.Is(err, synapse.ErrTerminationRelayUnavailable)
	if c.Pending() {
		if c.RetryUnresolvedRelay && c.UnresolvedRelay() && observe != nil && ctx.Err() == nil && (err == nil || unregistered || errors.Is(err, synapse.ErrTerminationObservationUnavailable)) {
			return completeRelay, taskengine.Result{}
		}
		return wait(err)
	}
	if ctx.Err() != nil || (err != nil && !unregistered && !errors.Is(err, synapse.ErrTerminationObservationUnavailable)) {
		return observeOnly, taskengine.Retry(errors.Join(ctx.Err(), err), "termination_observation_failed", save())
	}
	if unregistered || (c.AttemptNo > 1 && c.Unsent) {
		return directWithoutRelay, taskengine.Result{}
	}
	return submitRelay, taskengine.Result{}
}

// A provider may keep reporting a reverted transaction after a wallet retry.
// Its hash pair stays on the original attempt.
func (h *RetireHandler) filterRevertedRelay(ctx context.Context, replacementID int64, role storagereplacement.TerminationRole, result *synapse.TerminationResult) (*synapse.TerminationResult, error) {
	if result == nil || (result.TxHash == "" && result.ConfirmedTxHash == "") {
		return result, nil
	}
	attempts, err := h.deps.Repositories.Replacements.ListTerminationAttempts(ctx, []int64{replacementID})
	if err != nil {
		return nil, err
	}
	for _, a := range attempts {
		if a.Role != role || (!a.HasHash(result.TxHash) && !a.HasHash(result.ConfirmedTxHash)) {
			continue
		}
		if a.ReceiptStatus == nil || *a.ReceiptStatus != 0 || (result.ReceiptStatus != nil && *result.ReceiptStatus != 0) ||
			(result.TxHash != "" && !a.HasHash(result.TxHash)) || (result.ConfirmedTxHash != "" && !a.HasHash(result.ConfirmedTxHash)) {
			return nil, synapse.ErrTerminationEvidenceConflict
		}
		return &synapse.TerminationResult{EndEpoch: result.EndEpoch}, nil
	}
	return result, nil
}

// A reverted wallet transaction does not settle the relay it raced.
func (h *RetireHandler) recheckRelay(ctx context.Context, execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, target synapse.TerminationTarget, c *retirementCheckpoint) (retirementDecision, taskengine.Result) {
	observer, ok := h.deps.Terminator.(relayObserver)
	if !ok {
		return observeOnly, taskengine.Fail(errors.New("relay observation is unavailable"), "dependency_unavailable", nil)
	}
	checking := *c
	checking.CheckingRelay = true
	if err := execution.WriteCheckpoint(ctx, checking); err != nil {
		return observeOnly, retryTask(err, "termination_checkpoint_record_failed")
	}
	result, _, err := observer.ObserveTermination(ctx, target, synapse.TerminationResult{RelayRequested: true})
	if reason := terminationIdentityFailure(err); reason != "" {
		return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, reason)
	}
	result, lookupErr := h.filterRevertedRelay(ctx, input.ReplacementID, retirementRole(abandoned), result)
	if errors.Is(lookupErr, synapse.ErrTerminationEvidenceConflict) {
		return observeOnly, stopRetirement(abandoned, input.ReplacementID, lookupErr, "termination_evidence_conflict")
	}
	if lookupErr != nil {
		return observeOnly, retryTask(lookupErr, "termination_observation_failed")
	}
	if result != nil && (result.TxHash != "" || result.ConfirmedTxHash != "" || result.EndEpoch != nil) {
		if result.TxHash != "" || result.ConfirmedTxHash != "" {
			// Record the provider transaction independently of the failed wallet receipt.
			c.RetirementEvidence = storagereplacement.RetirementEvidence{
				EvidenceVersion: storagereplacement.RetirementEvidenceVersion,
				RelayOnly:       true, Sends: c.Sends, OtherRelayPending: c.OtherRelayPending,
			}
		}
		if conflict := mergeRetirementEvidence(c, result); conflict != nil {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, conflict, "termination_evidence_conflict")
		}
		return observeOnly, taskengine.Wait(model.TaskResumeModeRecover, "provider_confirmation", "Recording data set retirement", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	if c.recordRetryAfter(err) {
		return observeOnly, taskengine.WaitUntil(model.TaskResumeModeRecover, c.ProtocolNextObservationAt, "provider_confirmation", "Waiting to check data set retirement", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	if err != nil && !errors.Is(err, synapse.ErrTerminationRequestAbsent) && !errors.Is(err, synapse.ErrTerminationRelayUnavailable) && !errors.Is(err, synapse.ErrTerminationObservationUnavailable) {
		return observeOnly, taskengine.Retry(err, "termination_observation_failed", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	return retryReverted, taskengine.Result{}
}
