package dataset

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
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
		// Old admissions could be released on a single not-found response.
		// Never use a provider's later receipt to settle an unknown wallet send.
		if !fresh {
			c.RelayPending = true
			if c.AttemptNo == 0 && c.Sends == 0 && c.AttemptedAt.IsZero() && !c.HasTransaction() && !c.Unsent {
				c.RelayOnly = true
			}
			c.Direct = !c.RelayOnly
			c.RetryUnresolvedRelay = false
		}
		c.EvidenceVersion = storagereplacement.RetirementEvidenceVersion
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

func (h *RetireHandler) observeRetirement(ctx context.Context, execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, target synapse.TerminationTarget, c *retirementCheckpoint) (retirementDecision, taskengine.Result) {
	save := func() taskengine.Settlement { return retirementEvidenceSettlement(execution, input, abandoned, *c) }
	wait := func(err error) (retirementDecision, taskengine.Result) {
		return observeOnly, h.waitForRetirementEvidence(execution, input, abandoned, *c, err)
	}
	if time.Now().Before(c.ProtocolNextObservationAt) {
		if c.Pending() {
			var diagnostic error
			if c.ObservationDiagnostic != "" {
				diagnostic = errors.New(c.ObservationDiagnostic)
			}
			return wait(diagnostic)
		}
		return observeOnly, taskengine.WaitUntil(model.TaskResumeModeRecover, c.ProtocolNextObservationAt, "provider_confirmation", "Waiting to check data set retirement", save())
	}
	var observe func(context.Context, synapse.TerminationTarget, synapse.TerminationResult) (*synapse.TerminationResult, bool, error)
	if !c.RelayOnly && (c.AttemptNo > 1 || c.Direct && c.Pending()) {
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
			TxHash: c.TxHash, ConfirmedTxHash: c.ConfirmedTxHash, ReceiptStatus: c.ReceiptStatus,
		})
		if reason := terminationIdentityFailure(err); reason != "" {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, reason, save())
		}
		if mergeErr := mergeRetirementEvidence(c, observed); mergeErr != nil {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, mergeErr, "termination_evidence_conflict")
		}
		if errors.Is(err, synapse.ErrTerminationEvidenceConflict) {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, "termination_evidence_conflict", save())
		}
		if pending && !c.Pending() {
			c.RelayOnly, c.RelayPending = true, true
		}
		if c.HasTransaction() {
			c.RetryUnresolvedRelay = false
		}
		if errors.Is(err, synapse.ErrTerminationRequestAbsent) {
			err = nil
		}
		c.ObservationDiagnostic = errtext.Format(err)
		if c.TerminationEpoch != nil {
			return observeOnly, taskengine.Wait(model.TaskResumeModeRecover, "termination_epoch", "Recording data set retirement", save())
		}
		if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok && httpErr.RetryAfter > 0 {
			c.ProtocolNextObservationAt = time.Now().UTC().Add(httpErr.RetryAfter)
			if c.Pending() {
				return wait(err)
			}
			return observeOnly, taskengine.WaitUntil(model.TaskResumeModeRecover, c.ProtocolNextObservationAt, "provider_confirmation", "Waiting to check data set retirement", save())
		}
		if errors.Is(err, synapse.ErrTerminationTransactionFailed) {
			if c.RetryFailedTransaction && c.ReceiptStatus != nil && *c.ReceiptStatus == 0 && c.ConfirmedTxHash != "" {
				if c.Direct && !c.RelayOnly && c.RelayPending {
					return h.recheckRelay(ctx, execution, input, abandoned, target, c)
				}
				return retryReverted, taskengine.Result{}
			}
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, fmt.Errorf("data set termination transaction reverted; Retry checks the service and submits a new paid transaction if it is still active: %w", err), "termination_confirmation_failed", save())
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
	result, _, err := observer.ObserveTermination(ctx, target, synapse.TerminationResult{})
	if reason := terminationIdentityFailure(err); reason != "" {
		return observeOnly, stopRetirement(abandoned, input.ReplacementID, err, reason)
	}
	if result != nil && (result.TxHash != "" || result.ConfirmedTxHash != "" || result.EndEpoch != nil) {
		if result.TxHash != "" || result.ConfirmedTxHash != "" {
			if result.EndEpoch == nil && (result.TxHash == c.ConfirmedTxHash || result.ConfirmedTxHash == c.ConfirmedTxHash ||
				(c.TxHash != "" && (result.TxHash == c.TxHash || result.ConfirmedTxHash == c.TxHash))) {
				return retryReverted, taskengine.Result{}
			}
			// Record the provider transaction independently of the failed wallet receipt.
			c.RetirementEvidence = storagereplacement.RetirementEvidence{EvidenceVersion: storagereplacement.RetirementEvidenceVersion, RelayOnly: true, Sends: c.Sends}
		}
		if conflict := mergeRetirementEvidence(c, result); conflict != nil {
			return observeOnly, stopRetirement(abandoned, input.ReplacementID, conflict, "termination_evidence_conflict")
		}
		return observeOnly, taskengine.Wait(model.TaskResumeModeRecover, "provider_confirmation", "Recording data set retirement", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok && httpErr.RetryAfter > 0 {
		c.ProtocolNextObservationAt = time.Now().UTC().Add(httpErr.RetryAfter)
		return observeOnly, taskengine.WaitUntil(model.TaskResumeModeRecover, c.ProtocolNextObservationAt, "provider_confirmation", "Waiting to check data set retirement", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	if err != nil && !errors.Is(err, synapse.ErrTerminationRequestAbsent) && !errors.Is(err, synapse.ErrTerminationRelayUnavailable) && !errors.Is(err, synapse.ErrTerminationObservationUnavailable) {
		return observeOnly, taskengine.Retry(err, "termination_observation_failed", retirementEvidenceSettlement(execution, input, abandoned, *c))
	}
	return retryReverted, taskengine.Result{}
}
