package transfer

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
)

func (h *PullHandler) pullWithoutSource(ctx context.Context, execution taskengine.Execution, input storagepipeline.CopyGenerationInput, copyRow *model.StorageCopy) taskengine.Result {
	migration, err := h.CopyCoordinator.deps.Repositories.Contents.IsPendingReplacementCopy(ctx, copyRow.ID)
	if err != nil {
		return h.retryCopyTask(execution, input, copyRow, err, "replacement_load_failed")
	}
	recovery, err := h.copyRetryAllowsCache(ctx, execution, input)
	if err != nil {
		return h.retryCopyTask(execution, input, copyRow, err, "copy_recovery_load_failed")
	}
	if !migration && !recovery {
		return taskengine.Wait(model.TaskResumeModeExecute, "source", "Waiting for a readable storage source", nil)
	}
	available, err := copyCacheAvailable(ctx, h.CopyCoordinator.deps.Repositories, h.deps.Cache, copyRow)
	if err != nil {
		return h.retryCopyTask(execution, input, copyRow, err, "copy_cache_load_failed")
	}
	if !available {
		if !migration {
			return taskengine.Wait(model.TaskResumeModeExecute, "source", "Waiting for a readable storage source", nil)
		}
		err := errors.New("stored content migration has no readable source or local cache")
		if copyRow.CommitDecidedByRequest() {
			return h.failPullTask(execution, input, copyRow, "", err, "migration_cache_missing")
		}
		return taskengine.Fail(err, "migration_cache_missing", nil)
	}
	return h.advanceToCacheRestore(input, execution.ID(), "Replica is recovering from cache", "")
}

func (h *PullHandler) recoverPullFromCache(ctx context.Context, execution taskengine.Execution, input storagepipeline.CopyGenerationInput, copyRow *model.StorageCopy, pullAttemptID, lastError string) (taskengine.Result, bool) {
	migration, err := h.CopyCoordinator.deps.Repositories.Contents.IsPendingReplacementCopy(ctx, copyRow.ID)
	if err != nil {
		return retryTask(err, "replacement_load_failed"), true
	}
	if !migration {
		entry, err := h.CopyCoordinator.deps.Repositories.CacheEvictions.GetCacheEntry(ctx, copyRow.ContentID)
		if err != nil {
			return retryTask(err, "copy_cache_load_failed"), true
		}
		if entry == nil || entry.CacheActiveTaskID != nil {
			return taskengine.Result{}, false
		}
	}
	available, err := copyCacheAvailable(ctx, h.CopyCoordinator.deps.Repositories, h.deps.Cache, copyRow)
	if err != nil {
		return retryTask(err, "copy_cache_load_failed"), true
	}
	if !available {
		if !migration {
			return taskengine.Result{}, false
		}
		if copyRow.CommitDecidedByRequest() {
			return h.failPullTask(execution, input, copyRow, pullAttemptID,
				errors.New("stored content migration failed and its local cache is unavailable"), "migration_cache_missing"), true
		}
		return taskengine.Fail(errors.New("stored content migration failed and its local cache is unavailable"), "migration_cache_missing", func(ctx context.Context, repos *repository.Repositories) error {
			return repos.Contents.AbandonMigrationPull(ctx, copyRow.ID, input.Generation, execution.ID(), pullAttemptID)
		}), true
	}
	return h.advanceToCacheRestoreWithError(input, execution.ID(), "Replica is recovering from cache", pullAttemptID, lastError), true
}

func (h *PullHandler) pullHandler() *taskengine.FuncHandler {
	definition := h.copyDefinition(model.TaskTypeStoragePull)
	definition.MaxConcurrency = 4
	definition.Policy.MaxAttempts = 12
	return taskengine.NewFuncHandler(definition, func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
		return h.runPull(ctx, execution, true)
	}, func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
		return h.runPull(ctx, execution, false)
	},
	)
}

func (h *PullHandler) runPull(ctx context.Context, execution taskengine.Execution, mayPull bool) (result taskengine.Result) {
	input, copyRow, handled, result := h.authorizeCopyTask(ctx, execution)
	if handled {
		return result
	}
	checkpoint, hasCheckpoint, err := taskengine.DecodeCheckpoint[pullCheckpoint](execution)
	if err != nil || (hasCheckpoint && checkpoint.AttemptID == "") {
		return failPullOutcome(errors.Join(err, errors.New("pull checkpoint has no attempt identity")))
	}
	binding, err := h.CopyCoordinator.deps.Repositories.Contents.GetDataSetBindingByID(ctx, copyRow.StorageDataSetID)
	if err != nil {
		return retryTask(err, "storage_identity_load_failed")
	}
	identity, err := h.deps.Resolver.ExecutionIdentity(ctx, binding)
	if err != nil {
		if storagepipeline.IsExecutionIdentityError(err) {
			return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil)
		}
		return retryTask(err, "storage_identity_load_failed")
	}
	if hasCheckpoint {
		if err := checkpoint.Match(identity); err != nil {
			return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil)
		}
	}
	var attempt *storagepull.Attempt
	if hasCheckpoint {
		attempt, err = h.CopyCoordinator.deps.Repositories.Contents.GetPullAttempt(ctx, checkpoint.AttemptID, copyRow.ContentID, copyRow.StorageDataSetID)
	} else {
		attempt, err = h.CopyCoordinator.deps.Repositories.Contents.GetUnresolvedPullAttempt(ctx, copyRow.ContentID, copyRow.StorageDataSetID)
		if errors.Is(err, repository.ErrNotFound) {
			err = nil
		}
	}
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return failPullOutcome(err)
		}
		return retryTask(err, "pull_attempt_load_failed")
	}
	var pieceCID cid.Cid
	var extra []byte
	if attempt != nil {
		pieceCID, extra, err = pullAttemptRequest(attempt)
		if err != nil {
			return failPullOutcome(err)
		}
		if !hasCheckpoint {
			checkpoint.AttemptID = attempt.AttemptID
			checkpoint.ExecutionIdentity = identity
			if err := execution.WriteCheckpointWith(ctx, checkpoint, func(ctx context.Context, repos *repository.Repositories) error {
				return repos.Contents.ReservePullRequest(ctx, pullReservation(input, execution.ID(), attempt))
			}); err != nil {
				return retryTask(err, "pull_checkpoint_failed")
			}
		}
	}
	if copyRow.Status == model.StorageCopyStatusCommitted || copyRow.Status == model.StorageCopyStatusPieceReady || copyRow.Status == model.StorageCopyStatusCommitting {
		if attempt != nil {
			retrievalURL := ""
			if copyRow.RetrievalURL != nil {
				retrievalURL = *copyRow.RetrievalURL
			}
			return h.finishPieceTransfer(execution, input, copyRow, retrievalURL, pieceCID, attempt.AttemptID)
		}
		if copyRow.Status == model.StorageCopyStatusCommitted {
			return h.completeCopyTask(input, execution.ID(), "Replica is complete")
		}
		return h.handOffToCommit(input, execution.ID())
	}
	if attempt != nil && attempt.ResolvedAt != nil {
		return failPullOutcome(errors.New("pull attempt is already finished"))
	}
	if copyRow.TransferMethod == model.StorageCopyTransferMethodIngress && attempt == nil {
		return h.advanceCopyTask(input, execution.ID(), model.TaskTypeStorageStore, "Replica is ready for ingress")
	}
	if attempt == nil && !mayPull {
		return taskengine.Wait(model.TaskResumeModeExecute, "safe_to_execute", "Storage transfer is ready", nil)
	}
	_, target, _, _, err := copyContext(ctx, h.CopyCoordinator.deps.Repositories, h.deps.Resolver, copyRow)
	if err != nil {
		if attempt != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return failPullOutcome(err)
			}
			return retryTask(err, "copy_context_failed")
		}
		return h.copyContextFailure(execution, input, copyRow, err, true)
	}
	freshAttempt := attempt == nil
	if freshAttempt {
		if !copyRow.CommitSealed() {
			backlogged, err := commitBacklogFull(ctx, h.CopyCoordinator.deps.Repositories, h.deps.CommitMaxBacklog, copyRow)
			if err != nil {
				return h.retryCopyTask(execution, input, copyRow, err, "commit_backlog_check_failed")
			}
			if backlogged {
				return waitForCommitBacklog()
			}
		}
		sources, err := h.CopyCoordinator.deps.Repositories.Contents.ListReadableCommittedCopies(ctx, copyRow.ContentID)
		if err != nil {
			return h.retryCopyTask(execution, input, copyRow, err, "copy_source_load_failed")
		}
		if len(sources) == 0 {
			return h.pullWithoutSource(ctx, execution, input, copyRow)
		}
		last, err := h.CopyCoordinator.deps.Repositories.Contents.GetLastAbandonedPullAttempt(ctx, copyRow.ContentID, copyRow.StorageDataSetID)
		if err != nil {
			return h.retryCopyTask(execution, input, copyRow, err, "copy_source_load_failed")
		}
		source := choosePullSource(sources, last)
		pieceCID, err = cid.Parse(source.PieceCID)
		if err != nil {
			return h.failCopyTask(execution, input, copyRow, err, "source_identity_invalid")
		}
		extra, err = target.PresignForCommit(ctx, []storage.PieceInput{{PieceCID: pieceCID}})
		if err == nil {
			_, err = storagecommit.ExtraDataNonce(extra)
		}
		if err != nil {
			return h.retryCopyTask(execution, input, copyRow, err, "pull_presign_failed")
		}
		attemptID, err := newAttemptID()
		if err != nil {
			return h.failCopyTask(execution, input, copyRow, err, "pull_identity_failed")
		}
		attempt = &storagepull.Attempt{
			AttemptID: attemptID, ContentID: copyRow.ContentID, StorageDataSetID: copyRow.StorageDataSetID,
			Status:           storagepull.AttemptStatusAttempted,
			SourceProviderID: source.ProviderID, SourceDataSetID: source.DataSetID, SourcePieceID: source.PieceID,
			SourcePieceCID: source.PieceCID, SourceRetrievalURL: source.RetrievalURL,
			ExtraDataHex: hex.EncodeToString(extra),
		}
		checkpoint = pullCheckpoint{AttemptID: attemptID, ExecutionIdentity: identity}
	}
	if attempt.ProviderCompletedAt != nil {
		checkCtx, cancel := context.WithTimeout(ctx, pullSubmitTimeout)
		err := target.CheckWritable(checkCtx)
		cancel()
		if err != nil {
			if synapse.IsDataSetWriteBlocked(err) {
				return h.failPullTask(execution, input, copyRow, attempt.AttemptID, err, storagepull.FailurePaymentTerminated)
			}
			if synapse.IsDataSetServiceEnded(err) {
				return failPullOutcome(err)
			}
			return retryTask(err, "pull_writability_check_failed")
		}
		return h.observePullPiece(ctx, execution, input, copyRow, target, attempt, pieceCID, true)
	}
	if !mayPull && !checkpoint.Accepted {
		return h.observePullPiece(ctx, execution, input, copyRow, target, attempt, pieceCID, false)
	}
	if checkpoint.NextRequestAt.After(time.Now()) {
		return taskengine.WaitUntil(model.TaskResumeModeRecover, checkpoint.NextRequestAt, storagepull.WaitQueueFull, "Waiting for the provider to accept storage transfers", nil)
	}
	submit := func(ctx context.Context) (*storage.PullResult, error) {
		submitCtx, cancel := context.WithTimeout(ctx, pullSubmitTimeout)
		defer cancel()
		return target.SubmitPull(submitCtx, storage.PullRequest{
			Pieces: []cid.Cid{pieceCID}, ExtraData: extra,
			From: func(cid.Cid) string { return attempt.SourceRetrievalURL },
		})
	}
	var submitted *storage.PullResult
	var blocked error
	replayer, _ := target.(pullReplayer)
	key := "pull:" + attempt.AttemptID
	if checkpoint.Accepted {
		submitted, err = submit(ctx)
		if synapse.IsDataSetWriteBlocked(err) {
			if replayer == nil {
				return taskengine.Fail(err, storagepull.FailurePaymentTerminated, nil)
			}
			if !mayPull {
				return preparePullReplay(execution, key)
			}
			blocked = err
		}
	}
	if !checkpoint.Accepted || blocked != nil {
		// Consume the manual retry with the admission, even if the response is lost.
		manual := checkpoint.ReplayOnBlock
		checkpoint.ReplayOnBlock = false
		var status storage.PullStatus
		attempted, sendErr := execution.WithCheckpointedEffect(ctx, key, checkpoint,
			func(ctx context.Context, repos *repository.Repositories) error {
				return repos.Contents.ReservePullRequest(ctx, pullReservation(input, execution.ID(), attempt))
			}, func(ctx context.Context) error {
				if !checkpoint.Accepted {
					submitted, err = submit(ctx)
					if !manual || replayer == nil || !synapse.IsDataSetWriteBlocked(err) {
						return err
					}
					// The SDK stopped before POST, so this is still the same admission.
					blocked = err
				}
				ctx, cancel := context.WithTimeout(ctx, pullSubmitTimeout)
				defer cancel()
				status, err = replayer.ReplayPull(ctx, pieceCID, attempt.SourceRetrievalURL, extra)
				return err
			})
		if !attempted {
			return retryTask(sendErr, "pull_checkpoint_failed")
		}
		if blocked != nil {
			return h.finishPullReplay(ctx, execution, input, copyRow, checkpoint, blocked, status, sendErr)
		}
		err = sendErr
	}
	if errors.Is(err, pdp.ErrPullQueueFull) {
		checkpoint.NextRequestAt = pullRetryAt(err)
		var recordErr error
		if !checkpoint.Accepted {
			// Curio rolls back queue rejection, so only this admission is resolved.
			// The authorization and ownership remain available for recovery.
			recordErr = execution.ResolveOperation(ctx, key, checkpoint, nil)
		} else {
			recordErr = execution.WriteCheckpoint(ctx, checkpoint)
		}
		if recordErr != nil {
			return retryTask(errors.Join(err, recordErr), "pull_queue_delay_record_failed")
		}
		if !checkpoint.NextRequestAt.IsZero() {
			return taskengine.WaitUntil(model.TaskResumeModeRecover, checkpoint.NextRequestAt, storagepull.WaitQueueFull, "Waiting for the provider to accept storage transfers", nil)
		}
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, storagepull.WaitQueueFull, "Waiting for the provider to accept storage transfers", nil)
	}
	if synapse.IsDataSetWriteBlocked(err) {
		if freshAttempt {
			return h.failPullTask(execution, input, copyRow, attempt.AttemptID, err, storagepull.FailurePaymentTerminated)
		}
		return taskengine.Fail(err, storagepull.FailurePaymentTerminated, nil)
	}
	if err != nil {
		if synapse.ClassifyPullError(err) == synapse.PullErrorTerminal {
			return failPullOutcome(err)
		}
		return retryTask(err, "pull_request_failed")
	}
	status, err := pullResultStatus(submitted, pieceCID)
	if err != nil {
		return retryTask(err, "pull_status_invalid")
	}
	if submitted.Status == storage.PullStatusComplete && status == storage.PullStatusComplete {
		checkpoint.Accepted = true
		if err := execution.RecordEffectEvidence(ctx, checkpoint, func(ctx context.Context, repos *repository.Repositories) error {
			return repos.Contents.RecordPullCompletion(ctx, pullReservation(input, execution.ID(), attempt))
		}); err != nil {
			return retryTask(err, "pull_completion_record_failed")
		}
	} else if !checkpoint.Accepted {
		checkpoint.Accepted = true
		if err := execution.WriteCheckpoint(ctx, checkpoint); err != nil {
			return retryTask(err, "pull_acceptance_record_failed")
		}
	}
	switch status {
	case storage.PullStatusPending, storage.PullStatusInProgress, storage.PullStatusRetrying:
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Checking storage transfer", nil)
	case storage.PullStatusFailed:
		return h.failConfirmedPull(ctx, execution, input, copyRow, attempt, pdp.ErrPullFailed)
	case storage.PullStatusComplete:
		return h.observePullPiece(ctx, execution, input, copyRow, target, attempt, pieceCID, true)
	default:
		return retryTask(fmt.Errorf("unknown pull status %q", status), "pull_status_invalid")
	}
}

type pullReplayer interface {
	ReplayPull(context.Context, cid.Cid, string, []byte) (storage.PullStatus, error)
}

func pullRetryAt(err error) time.Time {
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok && httpErr.RetryAfter > 0 {
		return time.Now().UTC().Add(httpErr.RetryAfter)
	}
	return time.Time{}
}

func preparePullReplay(execution taskengine.Execution, key string) taskengine.Result {
	// Retire the acknowledged admission before fencing the status POST.
	return taskengine.Wait(model.TaskResumeModeExecute, "provider_confirmation", "Checking storage transfer",
		func(ctx context.Context, repos *repository.Repositories) error {
			if _, err := repos.Tasks.ObserveOperation(ctx, execution.ID(), execution.ClaimGeneration(), key); err != nil {
				return err
			}
			return repos.Tasks.ResolveOperation(ctx, execution.ID(), execution.ClaimGeneration(), key)
		})
}

func (h *PullHandler) finishPullReplay(
	ctx context.Context,
	execution taskengine.Execution,
	input storagepipeline.CopyGenerationInput,
	copyRow *model.StorageCopy,
	checkpoint pullCheckpoint,
	blocked error,
	status storage.PullStatus,
	err error,
) taskengine.Result {
	if err != nil {
		var saveDelay taskengine.Settlement
		if deadline := pullRetryAt(err); !deadline.IsZero() {
			checkpoint.NextRequestAt = deadline
			saveDelay = func(ctx context.Context, repos *repository.Repositories) error {
				raw, err := json.Marshal(checkpoint)
				if err != nil {
					return err
				}
				return repos.Tasks.WriteCheckpoint(ctx, execution.ID(), execution.ClaimGeneration(), raw)
			}
		}
		return taskengine.Fail(errors.Join(blocked, err), storagepull.FailurePaymentTerminated, saveDelay)
	}
	switch status {
	case storage.PullStatusPending, storage.PullStatusInProgress, storage.PullStatusRetrying:
		if !checkpoint.Accepted {
			checkpoint.Accepted = true
			if err := execution.RecordEffectEvidence(ctx, checkpoint, nil); err != nil {
				return retryTask(err, "pull_acceptance_record_failed")
			}
		}
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Checking storage transfer", nil)
	case storage.PullStatusFailed, storage.PullStatusComplete:
		return h.failPullTask(execution, input, copyRow, checkpoint.AttemptID, blocked, storagepull.FailurePaymentTerminated)
	default:
		return taskengine.Fail(blocked, storagepull.FailurePaymentTerminated, nil)
	}
}

func (h *PullHandler) observePullPiece(
	ctx context.Context,
	execution taskengine.Execution,
	input storagepipeline.CopyGenerationInput,
	copyRow *model.StorageCopy,
	target synapse.DataSetTarget,
	attempt *storagepull.Attempt,
	pieceCID cid.Cid,
	reportedComplete bool,
) taskengine.Result {
	state, err := h.pullPieceState(ctx, target, pieceCID)
	if err == nil && state == synapse.ParkedPieceReady {
		return h.finishPieceTransfer(execution, input, copyRow, target.PieceURL(pieceCID), pieceCID, attempt.AttemptID)
	}
	if err != nil {
		return retryTask(err, "pull_status_failed")
	}
	switch state {
	case synapse.ParkedPieceProcessing:
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Checking storage transfer", nil)
	case synapse.ParkedPieceMissing:
		if reportedComplete {
			return h.failConfirmedPull(ctx, execution, input, copyRow, attempt, errors.New("provider no longer has the completed pull piece"))
		}
		checkpoint, _, err := taskengine.DecodeCheckpoint[pullCheckpoint](execution)
		if err != nil {
			return taskengine.Fail(err, "invalid_checkpoint", nil)
		}
		if checkpoint.NextRequestAt.After(time.Now()) {
			return taskengine.WaitUntil(model.TaskResumeModeExecute, checkpoint.NextRequestAt, storagepull.WaitQueueFull, "Waiting for the provider to accept storage transfers", nil)
		}
		return taskengine.Wait(model.TaskResumeModeExecute, "provider_confirmation", "Checking storage transfer", nil)
	default:
		return retryTask(fmt.Errorf("unknown parked piece state %q", state), "pull_status_invalid")
	}
}

func (h *PullHandler) pullPieceState(ctx context.Context, target synapse.DataSetTarget, pieceCID cid.Cid) (synapse.ParkedPieceState, error) {
	if h.deps.ParkedPieces == nil {
		return "", errors.New("parked piece checker is unavailable")
	}
	statusCtx, cancel := context.WithTimeout(ctx, pullStatusTimeout)
	defer cancel()
	return h.deps.ParkedPieces.FindParkedPiece(statusCtx, target.ServiceURL(), pieceCID)
}

func (h *PullHandler) failConfirmedPull(ctx context.Context, execution taskengine.Execution, input storagepipeline.CopyGenerationInput, copyRow *model.StorageCopy, attempt *storagepull.Attempt, err error) taskengine.Result {
	err = fmt.Errorf("storage provider %s could not copy the piece from provider %s: %w", copyRow.ProviderID, attempt.SourceProviderID, err)
	if result, recovered := h.recoverPullFromCache(ctx, execution, input, copyRow, attempt.AttemptID, err.Error()); recovered {
		return result
	}
	return h.failPullTask(execution, input, copyRow, attempt.AttemptID, err, "pull_failed")
}
