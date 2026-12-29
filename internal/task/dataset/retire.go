package dataset

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	bindings "github.com/strahe/synaps3/internal/task/binding"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/storage"
)

type RetireDependencies struct {
	Repositories *repository.Repositories
	Terminator   synapse.ServiceTerminator
	Epochs       synapse.ChainEpochReader

	Logger *slog.Logger
}

type retirementCheckpoint struct {
	storagereplacement.RetirementEvidence
	ProtocolNextObservationAt time.Time `json:"protocol_next_observation_at,omitzero"`
	ObservationDiagnostic     string    `json:"observation_diagnostic,omitempty"`
	// Creation identity binds observations and termination requests to the same signing domain.
	Identity    *storage.ContextIdentity `json:"identity,omitempty"`
	PDPVerifier *common.Address          `json:"pdp_verifier,omitempty"`
}

type RetireHandler struct {
	*taskengine.FuncHandler
	deps RetireDependencies
}

func NewRetireHandler(deps RetireDependencies) (*RetireHandler, error) {
	if deps.Repositories == nil || deps.Repositories.Tasks == nil {
		return nil, errors.New("task repositories are required")
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}

	h := &RetireHandler{deps: deps}
	h.FuncHandler = h.dataSetRetireHandler()
	return h, nil
}

func (h *RetireHandler) dataSetRetireHandler() *taskengine.FuncHandler {
	definition := taskengine.Definition{
		Type: model.TaskTypeStorageDataSetRetire, InputVersion: 1, WorkStart: taskengine.WorkStartOnEffect,
		MaxConcurrency: 1,
		Codec: taskengine.StrictJSONCodec(func(input *storagereplacement.RetireInput) error {
			return storagereplacement.ValidateRetireInput(*input)
		}),
		Policy: taskengine.ExecutionPolicy{
			MaxAttempts: 10, Backoff: taskengine.BackoffPolicy{InitialDelay: 30 * time.Second, Multiplier: 2, MaximumDelay: 5 * time.Minute, Jitter: 0.2},
			ObservationWindow: 5 * time.Minute, ObservationInterval: 30 * time.Second,
		}, AllowRetry: true,
		Identity: taskengine.IdentityFromInput("storage_data_set", func(input storagereplacement.RetireInput) (int64, int64) {
			return input.DataSetID, input.Generation
		}),
		InspectRetry:  inspectRetirementRetry,
		BindSuccessor: transferRetirementOwner,
		PrepareRetry: func(_ context.Context, _ *repository.Repositories, source *model.Task) (taskengine.RetryPreparation, error) {
			checkpoint := source.Checkpoint
			var recovery retirementCheckpoint
			if source.FailureReason != nil && len(checkpoint) > 0 {
				if err := json.Unmarshal(checkpoint, &recovery); err != nil {
					return taskengine.RetryPreparation{}, err
				}
				// On the first admission, resolve the origin of a recorded
				// transaction before replacing the old authorization flags.
				if recovery.EvidenceVersion == 0 && recovery.AttemptNo == 1 && recovery.HasTransaction() && !recovery.LegacyObservation() {
					recovery.RestoreLegacyHistory()
				}
				failed, relay := recovery.AuthorizeRetry(*source.FailureReason)
				recovery.RetryFailedTransaction = failed
				recovery.RetryUnresolvedRelay = relay || (recovery.RetryUnresolvedRelay && recovery.legacyWalletRelease())
				recovery.RelayObservationExhausted = false
				var err error
				checkpoint, err = json.Marshal(recovery)
				if err != nil {
					return taskengine.RetryPreparation{}, err
				}
			}
			return taskengine.RetryPreparation{Request: taskengine.EnqueueRequest{Type: source.Type, Input: json.RawMessage(source.Input)}, Checkpoint: checkpoint, ResumeMode: model.TaskResumeModeRecover, Bind: transferRetirementOwner}, nil
		},
		CanManualRetry: func(task *model.Task) bool {
			return task == nil || task.FailureReason == nil || *task.FailureReason != "termination_outcome_unknown"
		},
	}
	return taskengine.NewFuncHandler(definition,
		func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
			return h.runDataSetRetirement(ctx, execution, true)
		},
		func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
			return h.runDataSetRetirement(ctx, execution, false)
		})
}

func inspectRetirementRetry(ctx context.Context, repos *repository.Repositories, source *model.Task) error {
	var input storagereplacement.RetireInput
	if err := json.Unmarshal(source.Input, &input); err != nil {
		return err
	}
	row, err := repos.Contents.GetDataSetBindingByID(ctx, input.DataSetID)
	if err != nil {
		return err
	}
	if row == nil || row.RetirementTaskID == nil || *row.RetirementTaskID != source.ID || row.RetirementGeneration != input.Generation {
		return repository.ErrConflict
	}
	return nil
}

func transferRetirementOwner(ctx context.Context, repos *repository.Repositories, source, next *model.Task) error {
	var input storagereplacement.RetireInput
	if err := json.Unmarshal(source.Input, &input); err != nil {
		return err
	}
	return repos.Contents.TransferRetireTaskOwner(ctx, input.DataSetID, input.Generation, source.ID, next.ID)
}

func (h *RetireHandler) runDataSetRetirement(ctx context.Context, execution taskengine.Execution, mayTerminate bool) taskengine.Result {
	input, err := taskengine.DecodeInput[storagereplacement.RetireInput](execution)
	if err != nil {
		return decodeFailure(string(model.TaskTypeStorageDataSetRetire), err)
	}
	dataSet, err := h.deps.Repositories.Contents.AuthorizeDataSetRetirementTask(ctx, input.DataSetID, input.Generation, execution.ID())
	if errors.Is(err, repository.ErrConflict) || errors.Is(err, repository.ErrNotFound) {
		return taskengine.Cancel("Data set retirement was superseded", nil)
	}
	if err != nil {
		return h.retryRetirement(execution, input.ReplacementID, err, "retirement_authorization_failed")
	}
	row, err := h.deps.Repositories.Replacements.GetByID(ctx, input.ReplacementID)
	if err != nil || row == nil {
		if err == nil {
			err = repository.ErrNotFound
		}
		return taskengine.Fail(err, "replacement_missing", nil)
	}
	abandoned := row.Status == storagereplacement.StatusSuperseded && input.DataSetID == row.TargetDataSetID
	if !abandoned && input.DataSetID != row.SourceDataSetID {
		return taskengine.Fail(errors.New("retirement data set does not belong to replacement"), "retirement_identity_mismatch", nil)
	}
	if dataSet.Status == model.StorageDataSetStatusRetired {
		return taskengine.Complete("Data set retired", func(ctx context.Context, repos *repository.Repositories) error {
			return repos.Contents.CompleteDataSetRetirementTask(ctx, input.DataSetID, input.Generation, execution.ID())
		})
	}
	if dataSet.DataSetID == nil || dataSet.DataSetID.IsZero() {
		return taskengine.Fail(errors.New("data set has no remote identity"), "retirement_identity_missing", nil)
	}

	recordedIdentity, err := bindings.RecordedIdentity(ctx, h.deps.Repositories, dataSet)
	if err != nil {
		if storagepipeline.IsExecutionIdentityError(err) {
			return stopRetirementIdentity(abandoned, row.ID, err)
		}
		return retryTask(err, "storage_identity_load_failed")
	}
	if h.deps.Terminator == nil {
		return taskengine.Fail(errors.New("data set terminator is unavailable"), "dependency_unavailable", nil)
	}
	if err := recordedIdentity.Match(storagepipeline.NewExecutionIdentity(h.deps.Terminator.ContextIdentity(), h.deps.Terminator.PDPVerifierAddress())); err != nil {
		return stopRetirementIdentity(abandoned, row.ID, err)
	}
	if dataSet.ClientDataSetID == nil || dataSet.ProviderID.IsZero() {
		return stopRetirementIdentity(abandoned, row.ID, storagepipeline.ErrExecutionIdentityMissing)
	}
	target := synapse.TerminationTarget{
		DataSetID: dataSet.DataSetID.SDK(), ProviderID: dataSet.ProviderID.SDK(), ClientDataSetID: dataSet.ClientDataSetID.SDK(),
	}
	var initialize taskengine.Settlement
	if execution.ClaimGeneration() == 1 && mayTerminate && len(execution.Checkpoint()) == 0 &&
		row.TerminationAttemptNo == 0 && row.AbandonedTerminationAttemptNo == 0 {
		initialize = retirementEvidenceSettlement(execution, input, abandoned, retirementCheckpoint{
			RetirementEvidence: storagereplacement.RetirementEvidence{EvidenceVersion: storagereplacement.RetirementEvidenceVersion},
			Identity:           recordedIdentity.Identity, PDPVerifier: recordedIdentity.PDPVerifier,
		})
	}
	var terminationEpoch *int64
	if abandoned {
		terminationEpoch = row.AbandonedTerminationEpoch
		sole, err := h.deps.Repositories.Replacements.CountAbandonedTargetSoleCopies(ctx, row.TargetDataSetID)
		if err != nil {
			return taskengine.Retry(err, "retirement_gate_failed", initialize).WithContentionSettlement(initialize)
		}
		if sole > 0 {
			return taskengine.Fail(fmt.Errorf("unused data set holds %d sole replicas", sole), "retirement_coverage", initialize)
		}
	} else {
		terminationEpoch = row.TerminationEpoch
		gate, err := h.deps.Repositories.Replacements.EvaluateRetirementGate(ctx, row.ID, nil)
		if err != nil {
			return taskengine.Retry(err, "retirement_gate_failed", initialize).WithContentionSettlement(initialize)
		}
		if len(gate.Blockers) > 0 {
			if containsString(gate.Blockers, "slot_ownership") {
				err := fmt.Errorf("retirement safety gate failed: %s", strings.Join(gate.Blockers, ", "))
				return taskengine.Fail(err, "retirement_gate_invalid", func(ctx context.Context, repos *repository.Repositories) error {
					return repos.Replacements.MarkCleanupAttention(ctx, row.ID, errtext.Format(err))
				})
			}
			return taskengine.Wait(model.TaskResumeModeRecover, "retirement_gate", "Waiting for safe data set retirement", initialize)
		}
	}

	checkpoint, hasCheckpoint, err := taskengine.DecodeCheckpoint[retirementCheckpoint](execution)
	if err != nil {
		return taskengine.Fail(err, "invalid_checkpoint", nil)
	}
	if !hasCheckpoint {
		checkpoint.Identity = recordedIdentity.Identity
		checkpoint.PDPVerifier = recordedIdentity.PDPVerifier
	}
	if hasCheckpoint {
		if err := (storagepipeline.ExecutionIdentity{Identity: checkpoint.Identity, PDPVerifier: checkpoint.PDPVerifier}).Match(recordedIdentity); err != nil {
			return stopRetirementIdentity(abandoned, row.ID, err)
		}
	}
	ledger := synapse.TerminationResult{EndEpoch: terminationEpoch}
	var attemptNo int64
	var released bool
	if abandoned {
		attemptNo, released = row.AbandonedTerminationAttemptNo, row.AbandonedTerminationUnsent
		ledger.ReceiptStatus = row.AbandonedTerminationReceiptStatus
		if row.AbandonedTerminationTxHash != nil {
			ledger.TxHash = *row.AbandonedTerminationTxHash
		}
		if row.AbandonedTerminationConfirmedTxHash != nil {
			ledger.ConfirmedTxHash = *row.AbandonedTerminationConfirmedTxHash
		}
	} else {
		attemptNo, released = row.TerminationAttemptNo, row.TerminationUnsent
		ledger.ReceiptStatus = row.TerminationReceiptStatus
		if row.TerminationTxHash != nil {
			ledger.TxHash = *row.TerminationTxHash
		}
		if row.TerminationConfirmedTxHash != nil {
			ledger.ConfirmedTxHash = *row.TerminationConfirmedTxHash
		}
	}
	if checkpoint.AttemptNo != 0 && attemptNo != 0 && checkpoint.AttemptNo != attemptNo {
		return stopRetirement(abandoned, row.ID, synapse.ErrTerminationEvidenceConflict, "termination_evidence_conflict")
	}
	verifyRelease := released && checkpoint.legacyWalletRelease()
	if checkpoint.AttemptNo == 0 {
		checkpoint.AttemptNo = attemptNo
	}
	if err := mergeRetirementEvidence(&checkpoint, &ledger); err != nil {
		return stopRetirement(abandoned, row.ID, err, "termination_evidence_conflict")
	}
	if terminationEpoch == nil && checkpoint.TerminationEpoch != nil {
		if *checkpoint.TerminationEpoch < 0 {
			return taskengine.Fail(errors.New("data set retirement checkpoint has an invalid epoch"), "invalid_checkpoint", nil)
		}
		return taskengine.Wait(model.TaskResumeModeRecover, "termination_epoch", "Recording data set retirement", retirementEvidenceSettlement(
			execution, input, abandoned, checkpoint,
		))
	}
	if terminationEpoch == nil {
		fresh := !hasCheckpoint && attemptNo == 0 && (input.CheckpointBeforeObservation || (execution.ClaimGeneration() == 1 && mayTerminate))
		if checkpoint.EvidenceVersion == 0 && (verifyRelease || checkpoint.AttemptNo > 1 || checkpoint.LegacyObservation()) {
			verified, err := checkpoint.verifyLegacyHistory(ctx, h.deps.Repositories, input, retirementRole(abandoned), execution.ID(), verifyRelease)
			if err != nil {
				return retryTask(err, "termination_observation_failed")
			}
			checkpoint.WalletOutcomeUnknown = !verified
			checkpoint.RelayOnly = verified && verifyRelease
		}
		if err := checkpoint.restoreHistory(fresh, released); err != nil {
			return taskengine.Fail(err, "invalid_checkpoint", nil)
		}
		decision, result := h.observeRetirement(ctx, execution, input, abandoned, target, &checkpoint)
		if decision == observeOnly {
			return result
		}
		if !mayTerminate {
			return taskengine.Wait(model.TaskResumeModeExecute, "safe_to_execute", "Data set is ready to retire", retirementEvidenceSettlement(execution, input, abandoned, checkpoint))
		}
		ended, err := h.deps.Terminator.VerifyTerminationTarget(ctx, target)
		if err != nil {
			var save taskengine.Settlement
			if _, observesRelay := h.deps.Terminator.(relayObserver); observesRelay {
				save = retirementEvidenceSettlement(execution, input, abandoned, checkpoint)
			}
			if reason := terminationIdentityFailure(err); reason != "" {
				return stopRetirement(abandoned, row.ID, err, reason, save)
			}
			return taskengine.Retry(err, "termination_payer_observation_failed", save)
		}
		if ended != nil && ended.EndEpoch != nil {
			checkpoint.TerminationEpoch = ended.EndEpoch
			return taskengine.Wait(model.TaskResumeModeRecover, "termination_epoch", "Recording data set retirement", retirementEvidenceSettlement(execution, input, abandoned, checkpoint))
		}
		identity := h.deps.Terminator.ContextIdentity()
		freshAttempt := decision == retryReverted
		resumeRelay := decision == completeRelay && checkpoint.AttemptNo != 0 && !checkpoint.Unsent
		previous := checkpoint
		nextAttempt := checkpoint.AttemptNo
		if nextAttempt == 0 {
			nextAttempt = 1
		} else if freshAttempt {
			nextAttempt++
		}
		direct := decision != submitRelay
		priorRelayPending := decision == completeRelay || previous.NeedsRelayRecheck()
		checkpoint = retirementCheckpoint{
			RetirementEvidence: storagereplacement.RetirementEvidence{
				EvidenceVersion: storagereplacement.RetirementEvidenceVersion,
				AttemptedAt:     time.Now().UTC(), AttemptNo: nextAttempt, Sends: checkpoint.Sends + 1,
				Direct: direct, RelayOnly: !direct, RelayPending: !direct || priorRelayPending,
				OtherRelayPending: previous.OtherRelayPending,
			},
			Identity: &identity, PDPVerifier: recordedIdentity.PDPVerifier,
		}
		terminate := h.deps.Terminator.TerminateService
		if direct {
			directTerminator, ok := h.deps.Terminator.(interface {
				TerminateServiceDirect(context.Context, synapse.TerminationTarget, synapse.TerminationHooks) (*synapse.TerminationResult, error)
			})
			if !ok {
				return stopRetirement(abandoned, row.ID, errors.New("direct data set termination is unavailable"), "dependency_unavailable")
			}
			terminate = directTerminator.TerminateServiceDirect
		}
		var priorRelay *storagereplacement.TerminationAttempt
		var alreadyEnded *synapse.TerminationResult
		attempted, err := execution.WithCheckpointedEffect(ctx, fmt.Sprintf("retire:%d", dataSet.ID), checkpoint, func(ctx context.Context, repos *repository.Repositories) error {
			if freshAttempt {
				if err := repos.Replacements.RecordTerminationEvidence(ctx, retirementEvidenceInput(input, execution.ID(), abandoned, previous)); err != nil {
					return err
				}
			}
			var err error
			priorRelay, err = repos.Replacements.BeginTerminationAttempt(ctx, repository.BeginTerminationAttemptInput{
				ReplacementID: input.ReplacementID, DataSetID: input.DataSetID, Generation: input.Generation, TaskID: execution.ID(), Role: retirementRole(abandoned),
				AttemptNo: nextAttempt, PreviousAttemptNo: previous.AttemptNo, ResumeUnresolved: resumeRelay, AttemptedAt: checkpoint.AttemptedAt,
			})
			if err == nil && resumeRelay && priorRelay == nil {
				return repository.ErrConflict
			}
			return err
		}, func(ctx context.Context) error {
			save := func() error {
				return execution.RecordEffectEvidence(ctx, checkpoint, func(ctx context.Context, repos *repository.Repositories) error {
					return repos.Replacements.RecordTerminationEvidence(ctx, retirementEvidenceInput(input, execution.ID(), abandoned, checkpoint))
				})
			}
			result, terminateErr := terminate(ctx, target, synapse.TerminationHooks{
				PriorRelay: decision == completeRelay,
				OnSubmitted: func(hash string) error {
					if err := mergeRetirementEvidence(&checkpoint, &synapse.TerminationResult{TxHash: hash}); err != nil {
						return err
					}
					return save()
				},
				BeforeDirect: func() error {
					if !direct {
						return errors.New("wallet termination was not admitted")
					}
					return nil
				},
			})
			if result != nil && result.AlreadyEnded && result.EndEpoch != nil && !checkpoint.HasTransaction() {
				alreadyEnded = result
				return synapse.ErrTerminationNotSent
			}
			if err := mergeRetirementEvidence(&checkpoint, result); err != nil {
				return errors.Join(terminateErr, err)
			}
			limited := checkpoint.recordRetryAfter(terminateErr)
			if limited {
				checkpoint.ObservationDiagnostic = errtext.Format(terminateErr)
			}
			if limited || checkpoint.ReceiptStatus != nil {
				return errors.Join(terminateErr, save())
			}
			return terminateErr
		})
		if err != nil && !attempted {
			return retryTask(err, "termination_not_started")
		}
		settlement := retirementEvidenceSettlement(execution, input, abandoned, checkpoint)
		if errors.Is(err, synapse.ErrTerminationEvidenceConflict) {
			return stopRetirement(abandoned, row.ID, err, "termination_evidence_conflict", settlement)
		}
		if errors.Is(err, synapse.ErrTerminationNotSent) && !checkpoint.HasTransaction() && checkpoint.TerminationEpoch == nil {
			// A failed wallet preparation cannot release an earlier relay.
			checkpoint.Unsent = !resumeRelay
			checkpoint.RelayPending = priorRelayPending
			checkpoint.RelayOnly = checkpoint.RelayPending || !direct
			checkpoint.Direct = false
			if priorRelay != nil {
				checkpoint.AttemptedAt = previous.AttemptedAt
			}
			if alreadyEnded != nil {
				checkpoint.TerminationEpoch = alreadyEnded.EndEpoch
				if decision == completeRelay {
					observed, lookupErr := h.filterRevertedRelay(ctx, input.ReplacementID, retirementRole(abandoned), alreadyEnded)
					if lookupErr == nil {
						_ = mergeRetirementEvidence(&checkpoint, observed)
					}
				}
				return taskengine.Wait(model.TaskResumeModeRecover, "termination_epoch", "Recording data set retirement",
					retirementReleaseSettlement(execution, input, abandoned, checkpoint, priorRelay))
			}
			release := retirementReleaseSettlement(execution, input, abandoned, checkpoint, priorRelay)
			if synapse.IsTerminationBlocked(err) {
				return stopRetirement(abandoned, row.ID, err, "termination_blocked", release)
			}
			if reason := terminationIdentityFailure(err); reason != "" {
				return stopRetirement(abandoned, row.ID, err, reason, release)
			}
			return taskengine.RetryInMode(err, "termination_not_sent", model.TaskResumeModeExecute, release).WithContentionSettlement(release)
		}
		if synapse.IsTerminationBlocked(err) {
			return stopRetirement(abandoned, row.ID, err, "termination_blocked", settlement)
		}
		if reason := terminationIdentityFailure(err); reason != "" {
			return stopRetirement(abandoned, row.ID, err, reason, settlement)
		}
		if err != nil {
			if ctx.Err() == nil {
				h.deps.Logger.Warn("storage service termination request failed",
					"task_id", execution.ID(), "storage_data_set_id", dataSet.ID, "sends", checkpoint.Sends,
					"error", errtext.Format(err))
			}
			if checkpoint.TerminationEpoch == nil {
				return h.waitForRetirementEvidence(execution, input, abandoned, checkpoint, err)
			}
			return taskengine.RetryInMode(err, "provider_confirmation", model.TaskResumeModeRecover, settlement).WithContentionSettlement(settlement)
		}
		if checkpoint.TerminationEpoch == nil {
			return h.waitForRetirementEvidence(execution, input, abandoned, checkpoint, nil)
		}
		if *checkpoint.TerminationEpoch < 0 {
			checkpoint.TerminationEpoch = nil
			return stopRetirement(abandoned, row.ID,
				errors.New("data set termination returned an invalid epoch"), "termination_outcome_unknown", retirementEvidenceSettlement(execution, input, abandoned, checkpoint))
		}
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "termination_epoch", "Waiting for data set retirement", settlement)
	}
	if h.deps.Epochs == nil {
		return taskengine.Fail(errors.New("chain epoch reader is unavailable"), "dependency_unavailable", nil)
	}
	observedEpoch, err := h.deps.Epochs.CurrentEpoch(ctx)
	if err != nil {
		return retryTask(err, "termination_epoch_observation_failed")
	}
	if observedEpoch < *terminationEpoch {
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "termination_epoch", "Waiting for data set retirement", nil)
	}
	return taskengine.Complete("Data set retired", func(ctx context.Context, repos *repository.Repositories) error {
		if abandoned {
			if err := repos.Replacements.CompleteAbandonedTargetTermination(ctx, row.ID); err != nil {
				return err
			}
		} else {
			// A task retried after it stopped for attention finishes with the
			// replacement still marked for it. The retirement it was stopped on is
			// done, so the replacement returns to retiring and completes.
			if err := repos.Replacements.BeginRetirement(ctx, row.ID); err != nil && !errors.Is(err, repository.ErrConflict) {
				return err
			}
			if err := repos.Replacements.CompleteRetirement(ctx, row.ID, observedEpoch); err != nil {
				return err
			}
		}
		return repos.Contents.CompleteDataSetRetirementTask(ctx, input.DataSetID, input.Generation, execution.ID())
	})
}

func mergeRetirementEvidence(checkpoint *retirementCheckpoint, result *synapse.TerminationResult) error {
	if result == nil {
		return nil
	}
	if (checkpoint.TxHash != "" && result.TxHash != "" && checkpoint.TxHash != result.TxHash) ||
		(checkpoint.ConfirmedTxHash != "" && result.ConfirmedTxHash != "" && checkpoint.ConfirmedTxHash != result.ConfirmedTxHash) ||
		(checkpoint.ReceiptStatus != nil && result.ReceiptStatus != nil && *checkpoint.ReceiptStatus != *result.ReceiptStatus) ||
		(checkpoint.TerminationEpoch != nil && result.EndEpoch != nil && *checkpoint.TerminationEpoch != *result.EndEpoch) {
		return synapse.ErrTerminationEvidenceConflict
	}
	if result.TxHash != "" {
		checkpoint.TxHash = result.TxHash
	}
	if result.ConfirmedTxHash != "" {
		checkpoint.ConfirmedTxHash = result.ConfirmedTxHash
	}
	if result.ReceiptStatus != nil {
		checkpoint.ReceiptStatus = result.ReceiptStatus
	}
	if result.EndEpoch != nil {
		checkpoint.TerminationEpoch = result.EndEpoch
	}
	if checkpoint.RelayOnly && checkpoint.HasTransaction() {
		checkpoint.Direct = false
		checkpoint.RelayPending = checkpoint.OtherRelayPending
		checkpoint.RetryUnresolvedRelay = false
	}
	return nil
}

func (h *RetireHandler) waitForRetirementEvidence(execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, checkpoint retirementCheckpoint, diagnostic error) taskengine.Result {
	timeoutErr := fmt.Errorf("data set termination is still unconfirmed after %s", execution.Policy().ObservationWindow)
	if checkpoint.UnresolvedRelay() {
		timeoutErr = fmt.Errorf("data set termination is still unconfirmed after %s. Once retries run out, Retry may submit a paid termination from your wallet; the provider may still terminate the data set", execution.Policy().ObservationWindow)
	}
	save := func(ctx context.Context, repos *repository.Repositories) error {
		return retirementEvidenceSettlement(execution, input, abandoned, checkpoint)(ctx, repos)
	}
	return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Waiting for data set retirement", save).
		WithObservationWindow("termination_confirmation", timeoutErr, model.TaskResumeModeRecover).
		WithDiagnostic(diagnostic).
		WithRetrySettlements(nil, func(ctx context.Context, repos *repository.Repositories) error {
			checkpoint.RelayObservationExhausted = checkpoint.UnresolvedRelay()
			if abandoned {
				return nil
			}
			return repos.Replacements.MarkCleanupAttention(ctx, input.ReplacementID, errtext.Format(errors.Join(timeoutErr, diagnostic)))
		})
}

func retirementRole(abandoned bool) storagereplacement.TerminationRole {
	if abandoned {
		return storagereplacement.TerminationRoleAbandonedTarget
	}
	return storagereplacement.TerminationRoleSource
}

func retirementEvidenceInput(input storagereplacement.RetireInput, taskID int64, abandoned bool, checkpoint retirementCheckpoint) repository.RecordTerminationEvidenceInput {
	return repository.RecordTerminationEvidenceInput{
		ReplacementID: input.ReplacementID, DataSetID: input.DataSetID, Generation: input.Generation, TaskID: taskID, Role: retirementRole(abandoned),
		AttemptNo: checkpoint.AttemptNo, ReceiptStatus: checkpoint.ReceiptStatus,
		TxHash: checkpoint.TxHash, ConfirmedTxHash: checkpoint.ConfirmedTxHash, Epoch: checkpoint.TerminationEpoch,
	}
}

func retirementEvidenceSettlement(execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, checkpoint retirementCheckpoint) taskengine.Settlement {
	return func(ctx context.Context, repos *repository.Repositories) error {
		raw, err := json.Marshal(checkpoint)
		if err != nil {
			return err
		}
		if err := repos.Tasks.WriteCheckpoint(ctx, execution.ID(), execution.ClaimGeneration(), raw); err != nil {
			return err
		}
		if checkpoint.AttemptNo == 0 && !checkpoint.HasTransaction() && checkpoint.TerminationEpoch == nil {
			return nil
		}
		return repos.Replacements.RecordTerminationEvidence(ctx, retirementEvidenceInput(input, execution.ID(), abandoned, checkpoint))
	}
}

func retirementReleaseSettlement(execution taskengine.Execution, input storagereplacement.RetireInput, abandoned bool, checkpoint retirementCheckpoint, priorRelay *storagereplacement.TerminationAttempt) taskengine.Settlement {
	return func(ctx context.Context, repos *repository.Repositories) error {
		// Restore the previous owner before attributing a late relay receipt.
		admission := retirementCheckpoint{}
		admission.AttemptNo = checkpoint.AttemptNo
		evidence := retirementEvidenceInput(input, execution.ID(), abandoned, admission)
		evidence.RestoreRelay = priorRelay
		if err := repos.Replacements.RecordTerminationUnsent(ctx, evidence); err != nil {
			return err
		}
		return retirementEvidenceSettlement(execution, input, abandoned, checkpoint)(ctx, repos)
	}
}

func (h *RetireHandler) retryRetirement(_ taskengine.Execution, _ int64, err error, reason string) taskengine.Result {
	return retryTask(err, reason)
}

func stopRetirement(abandoned bool, replacementID int64, err error, reason string, evidence ...taskengine.Settlement) taskengine.Result {
	persist := func(ctx context.Context, repos *repository.Repositories) error {
		for _, settlement := range evidence {
			if settlement != nil {
				if err := settlement(ctx, repos); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if abandoned {
		return taskengine.Fail(err, reason, persist).WithContentionSettlement(persist)
	}
	return taskengine.Fail(err, reason, func(ctx context.Context, repos *repository.Repositories) error {
		if recordErr := persist(ctx, repos); recordErr != nil {
			return recordErr
		}
		return repos.Replacements.MarkCleanupAttention(ctx, replacementID, errtext.Format(err))
	}).WithContentionSettlement(persist)
}

func stopRetirementIdentity(abandoned bool, replacementID int64, err error) taskengine.Result {
	reason := storagepipeline.ExecutionIdentityFailure(err)
	if errors.Is(err, storagepipeline.ErrExecutionIdentityChanged) {
		reason = "termination_identity_changed"
	}
	return stopRetirement(abandoned, replacementID, err, reason)
}

func containsString(values []string, wanted string) bool {
	return slices.Contains(values, wanted)
}
