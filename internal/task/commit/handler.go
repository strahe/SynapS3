package commit

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	bindingtask "github.com/strahe/synaps3/internal/task/binding"
	idtypes "github.com/strahe/synaps3/internal/types"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
)

const (
	commitQueueMessage = "Waiting to submit the batch"
)

// commitCheckpoint fences the latest send; the request row holds durable
// submission evidence.
type commitCheckpoint struct {
	storagepipeline.ExecutionIdentity
	RequestID    string    `json:"request_id"`
	Sends        int       `json:"sends"`
	SentAt       time.Time `json:"sent_at"`
	TxHash       string    `json:"transaction_id,omitempty"`
	NextResendAt time.Time `json:"next_resend_at,omitzero"`
}

func (h *Handler) commitHandler() *taskengine.FuncHandler {
	definition := taskengine.Definition{
		Type: model.TaskTypeStorageCommit, InputVersion: 1, WorkStart: taskengine.WorkStartOnEffect,
		MaxConcurrency: 4,
		Codec: taskengine.StrictJSONCodec(func(input *storagepipeline.CommitRequestInput) error {
			return storagepipeline.ValidateCommitRequestInput(*input)
		}),
		Policy: taskengine.ExecutionPolicy{
			MaxAttempts: 6, Backoff: taskengine.BackoffPolicy{InitialDelay: time.Minute, Multiplier: 2, MaximumDelay: 30 * time.Minute, Jitter: 0.2},
			ResendBackoff: &taskengine.BackoffPolicy{InitialDelay: 5 * time.Minute, Multiplier: 2, MaximumDelay: 30 * time.Minute},
		}, AllowRetry: true,
		CanManualRetry: func(source *model.Task) bool {
			return source != nil && source.FailureReason != nil && *source.FailureReason != "invalid_checkpoint"
		},
		Identity: func(canonical json.RawMessage) (taskengine.Identity, error) {
			var input storagepipeline.CommitRequestInput
			if err := json.Unmarshal(canonical, &input); err != nil {
				return taskengine.Identity{}, fmt.Errorf("decoding task identity: %w", err)
			}
			if input.RequestID == "" {
				return taskengine.Identity{}, errors.New("task identity request ID is required")
			}
			return taskengine.Identity{SubjectType: model.TaskSubjectStorageCommitRequest, SubjectKey: input.RequestID, Generation: new(int64(0))}, nil
		},
	}

	definition.InspectRetry = func(ctx context.Context, repos *repository.Repositories, source *model.Task) error {
		var input storagepipeline.CommitRequestInput
		if err := json.Unmarshal(source.Input, &input); err != nil {
			return err
		}
		row, err := repos.Contents.GetCommitRequest(ctx, input.RequestID)
		if err != nil {
			return err
		}
		if row == nil || row.TaskID == nil || *row.TaskID != source.ID {
			return repository.ErrConflict
		}
		if row.AttentionCode != nil && !storagecommit.AttentionCode(*row.AttentionCode).Valid() {
			return repository.ErrConflict
		}
		return nil
	}
	definition.BindSuccessor = func(ctx context.Context, repos *repository.Repositories, old, next *model.Task) error {
		var input storagepipeline.CommitRequestInput
		if err := json.Unmarshal(old.Input, &input); err != nil {
			return err
		}
		return repos.Contents.TransferCommitTaskOwner(ctx, input.RequestID, old.ID, next.ID)
	}
	return taskengine.NewFuncHandler(definition, func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
		return h.runCommit(ctx, execution, true)
	}, func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
		return h.runCommit(ctx, execution, false)
	},
	)
}

// commitRun is one claim of a request's task.
type commitRun struct {
	identity   storagepipeline.ExecutionIdentity
	execution  taskengine.Execution
	checkpoint commitCheckpoint
	request    *storagecommit.Request
	binding    *model.StorageDataSet
	advancer   storagecommit.Advancer
	mayExec    bool
}

func (r commitRun) taskID() int64 { return r.execution.ID() }

func (h *Handler) runCommit(ctx context.Context, execution taskengine.Execution, mayExecute bool) (result taskengine.Result) {
	input, err := taskengine.DecodeInput[storagepipeline.CommitRequestInput](execution)
	if err != nil {
		return decodeFailure(string(execution.Type()), err)
	}
	request, err := h.deps.Repositories.Contents.GetCommitRequest(ctx, input.RequestID)
	if errors.Is(err, repository.ErrNotFound) {
		return taskengine.Cancel("Batch no longer exists", nil)
	}
	if err != nil {
		return retryTask(err, "commit_request_load_failed")
	}
	switch {
	case request.Status == storagecommit.RequestStatusConfirmed:
		return taskengine.Complete("Batch confirmed", nil)
	case request.Status == storagecommit.RequestStatusAbandoned:
		return taskengine.Complete("Batch was given up", nil)
	case request.TaskID == nil || *request.TaskID != execution.ID():
		return taskengine.Cancel("Batch is handled by another task", nil)
	}
	binding, err := h.deps.Repositories.Contents.GetDataSetBindingByID(ctx, request.StorageDataSetID)
	if err != nil || binding == nil {
		if err == nil {
			err = repository.ErrNotFound
		}
		return retryTask(err, "dataset_load_failed")
	}
	identity, err := h.deps.Resolver.ExecutionIdentity(ctx, binding)
	if err != nil {
		if storagepipeline.IsExecutionIdentityError(err) {
			return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil)
		}
		return retryTask(err, "storage_identity_load_failed")
	}
	if input.Present() {
		if err := input.Match(identity); err != nil {
			return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil)
		}
	}
	checkpoint, hasCheckpoint, err := taskengine.DecodeCheckpoint[commitCheckpoint](execution)
	if err != nil {
		return taskengine.Fail(err, "invalid_checkpoint", nil)
	}
	if hasCheckpoint {
		if err := checkpoint.Match(identity); err != nil {
			return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil)
		}
	}
	run := commitRun{
		identity: identity, checkpoint: checkpoint,
		execution: execution, request: request, binding: binding, mayExec: mayExecute,
		advancer: storagecommit.Advancer{Nonces: h.deps.CommitNonces},
	}
	//exhaustive:enforce
	switch request.Status {
	case storagecommit.RequestStatusCollecting:
		return h.runCollectingCommit(ctx, run)
	case storagecommit.RequestStatusReady:
		return h.runReadyCommit(ctx, run, nil)
	case storagecommit.RequestStatusSubmitted:
		return h.runSubmittedCommit(ctx, run)
	case storagecommit.RequestStatusConfirmed, storagecommit.RequestStatusAbandoned:
		return taskengine.Complete("Batch is settled", nil)
	default:
		return taskengine.Fail(fmt.Errorf("batch has unknown status %q", request.Status), "commit_status_unknown", nil)
	}
}

// runCollectingCommit seals the next batch only when the data set can submit it.
func (h *Handler) runCollectingCommit(ctx context.Context, run commitRun) taskengine.Result {
	members, err := h.deps.Repositories.Contents.ListCommitRequestMembers(ctx, run.request.RequestID)
	if err != nil {
		return retryTask(err, "commit_members_load_failed")
	}
	if len(members) == 0 {
		return taskengine.Complete("No stored data is waiting to be submitted", h.abandonCommitSettlement(run, "no replicas are left to submit"))
	}
	maxPieces := h.commitMaxPieces(run.binding)
	now := time.Now()
	oldest := now
	if members[0].CommitReadyAt != nil {
		oldest = *members[0].CommitReadyAt
	}
	input := storagecommit.SealInput{
		Members: len(members), OldestJoinedAt: oldest, Now: now,
		MaxPieces: maxPieces, MaxWait: h.deps.CommitMaxWait,
		Draining:        run.binding.Status == model.StorageDataSetStatusDraining,
		ManualRequested: run.request.SealRequestedAt != nil,
	}
	seal, _ := storagecommit.ShouldSeal(input)
	waitReason, message := "collecting", "Waiting for more stored data to submit together"
	if !seal {
		input.CachePressure, err = h.commitCachePressure(ctx, run.request.RequestID)
		if err != nil {
			return retryTask(err, "cache_pressure_load_failed")
		}
		seal, _ = storagecommit.ShouldSeal(input)
	}
	if seal {
		queue, err := h.deps.Repositories.Contents.CommitQueueState(ctx, run.request.StorageDataSetID, now)
		if err != nil {
			return retryTask(err, "commit_queue_load_failed")
		}
		seal = queue.Submitted < storagecommit.MaxSubmittedRequestsPerDataSet && queue.ReadyHead == ""
		if !seal {
			waitReason, message = storagecommit.CommitQueueWaitReason, "Collecting more data; waiting for earlier batches"
		}
		h.deps.Logger.DebugContext(ctx, "commit batch scheduling",
			"request_id", run.request.RequestID, "storage_data_set_id", run.request.StorageDataSetID,
			"members", len(members), "selected_members", min(len(members), maxPieces),
			"cache_pressure", input.CachePressure, "submitted_requests", queue.Submitted,
			"ready_head", queue.ReadyHead, "seal", seal)
	}
	if !seal {
		return taskengine.Wait(model.TaskResumeModeRecover, waitReason, message, nil)
	}
	if !run.mayExec {
		return taskengine.Wait(model.TaskResumeModeExecute, "safe_to_execute", "Batch is ready to submit", nil)
	}

	target, err := h.deps.Resolver.OpenReadyDataSet(ctx, run.binding)
	if err != nil {
		return h.commitTargetUnavailable(err)
	}
	signed := members[:min(len(members), maxPieces)]
	for {
		extraHex, sealErr := h.signCommitMembers(ctx, target, signed)
		if sealErr == nil {
			if result, ok := h.checkCommitFunding(ctx, run, target, signed); !ok {
				return result
			}
			err = h.sealCommit(ctx, run, signed, extraHex)
			break
		}
		if !errors.Is(sealErr, storage.ErrInvalidArgument) || len(signed) == 1 {
			return retryTask(sealErr, "commit_sign_failed")
		}
		// A request that does not fit one add-pieces message is signed again
		// with fewer pieces; the rest join the next request.
		signed = signed[:len(signed)/2]
	}
	if errors.Is(err, repository.ErrConflict) {
		return taskengine.Wait(model.TaskResumeModeRecover, "collecting", "Stored data waiting to submit changed", nil)
	}
	if err != nil {
		return retryTask(err, "commit_seal_failed")
	}
	run.request, err = h.deps.Repositories.Contents.GetCommitRequest(ctx, run.request.RequestID)
	if err != nil {
		return retryTask(err, "commit_request_load_failed")
	}
	return h.runReadyCommit(ctx, run, &fundedBatch{target: target, members: signed})
}

func (h *Handler) signCommitMembers(ctx context.Context, target synapse.DataSetTarget, members []repository.CommitRequestMember) (string, error) {
	pieces := make([]storage.PieceInput, len(members))
	addPieces := make([]pdp.AddPieceInput, len(members))
	for i, member := range members {
		pieceCID, err := cid.Parse(member.PieceCID)
		if err != nil {
			return "", fmt.Errorf("%w: replica %d has no valid piece identity", storage.ErrInvalidArgument, member.ID)
		}
		pieces[i] = storage.PieceInput{PieceCID: pieceCID}
		addPieces[i] = pdp.AddPieceInput{PieceCID: pieceCID}
	}
	extraData, err := target.PresignForCommit(ctx, pieces)
	if err != nil {
		return "", err
	}
	if _, err := storagecommit.ExtraDataNonce(extraData); err != nil {
		return "", fmt.Errorf("validating signed batch: %w", err)
	}
	size, err := pdp.EstimateAddPiecesMessageSize(addPieces, extraData)
	if err != nil {
		return "", err
	}
	if size > pdp.MaxAddPiecesMessageSize {
		return "", fmt.Errorf("%w: batch of %d pieces needs %d bytes", storage.ErrInvalidArgument, len(members), size)
	}
	return hex.EncodeToString(extraData), nil
}

func (h *Handler) sealCommit(ctx context.Context, run commitRun, members []repository.CommitRequestMember, extraHex string) error {
	sealMembers := make([]repository.SealMember, len(members))
	for i, member := range members {
		sealMembers[i] = repository.SealMember{CopyID: member.ID, ContentID: member.ContentID, PieceCID: member.PieceCID}
	}
	return run.execution.WriteCheckpointWith(ctx, commitCheckpoint{ExecutionIdentity: run.identity, RequestID: run.request.RequestID}, func(ctx context.Context, repos *repository.Repositories) error {
		spilled, err := repos.Contents.SealCommitRequest(ctx, repository.SealCommitRequestInput{
			RequestID: run.request.RequestID, TaskID: run.taskID(), Members: sealMembers, ExtraDataHex: extraHex,
		})
		if err != nil {
			return err
		}
		if len(spilled) == 0 {
			return nil
		}
		requestID, err := storagecommit.NewRequestID()
		if err != nil {
			return err
		}
		taskID, err := h.enqueueCommitTask(ctx, repos, requestID, run.binding.ID, time.Time{})
		if err != nil {
			return err
		}
		return repos.Contents.CreateCollectingCommitRequest(ctx, repository.CreateCommitRequestInput{
			RequestID: requestID, TaskID: taskID, StorageDataSetID: run.request.StorageDataSetID, CopyIDs: spilled,
		})
	})
}

// runReadyCommit sends a signed request once every member is transferred and
// its data set has room.
func (h *Handler) runReadyCommit(ctx context.Context, run commitRun, funded *fundedBatch) taskengine.Result {
	request := run.request
	members, transferring, stalled, err := h.commitMemberProgress(ctx, run)
	if err != nil {
		return retryTask(err, "commit_members_load_failed")
	}
	if len(stalled) > 0 {
		return h.retryStalledMembers(ctx, run, stalled, storagecommit.Observation{})
	}
	if transferring {
		return waitForCommitMembers(nil)
	}
	if request.RetryAt != nil && request.RetryAt.After(time.Now()) {
		return taskengine.WaitUntil(model.TaskResumeModeExecute, *request.RetryAt, storagecommit.ProviderRejectedWaitReason,
			"Provider refused the batch; trying again later", nil)
	}
	// Requests leave in order and a data set holds few in flight. Settling one
	// wakes the next, so a request that is not next waits without touching the
	// chain or the provider.
	queue, err := h.deps.Repositories.Contents.CommitQueueState(ctx, request.StorageDataSetID, time.Now())
	if err != nil {
		return retryTask(err, "commit_queue_load_failed")
	}
	if queue.Submitted >= storagecommit.MaxSubmittedRequestsPerDataSet || queue.ReadyHead != request.RequestID {
		return taskengine.Wait(model.TaskResumeModeExecute, storagecommit.CommitQueueWaitReason, commitQueueMessage, nil)
	}
	target, commit, result, ok := h.loadCommit(ctx, run)
	if !ok {
		return result
	}
	if !run.mayExec {
		return taskengine.Wait(model.TaskResumeModeExecute, "safe_to_execute", "Batch is ready to submit", nil)
	}
	prepared := run.advancer.Prepare(ctx, commit)
	//exhaustive:enforce
	switch prepared.Outcome {
	case storagecommit.PrepareRetry:
		return taskengine.RetryInMode(prepared.Cause, "dataset", model.TaskResumeModeExecute, nil)
	case storagecommit.PrepareConfirmed:
		return h.confirmCommit(run, target, commit, storagecommit.Confirmation{FirstPieceID: prepared.Proof.FirstPieceID})
	case storagecommit.PrepareConflict:
		return h.resignCommit(run, "its nonce was used by another request; its pieces are signed again")
	case storagecommit.PrepareAbandon:
		return h.abandonCommit(run, prepared.Cause)
	case storagecommit.PrepareSend:
		if len(members) != request.PieceCount {
			return taskengine.Fail(errors.New("batch members are incomplete"), "commit_pieces_invalid", nil)
		}
		if !funded.matches(target, members) {
			if result, ok := h.checkCommitFunding(ctx, run, target, members); !ok {
				return result
			}
		}
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch check %d", prepared.Outcome), "commit_prepare_invalid", nil)
	}

	var sent storagecommit.SendResult
	now := time.Now().UTC().Truncate(time.Microsecond)
	resendAt, err := run.execution.ResendAt(now, 1)
	if err != nil {
		return retryTask(err, "commit_policy_invalid")
	}
	run.checkpoint = commitCheckpoint{ExecutionIdentity: run.identity, RequestID: request.RequestID, Sends: 1, SentAt: now, NextResendAt: resendAt}
	attempted, err := run.execution.WithCheckpointedEffect(ctx, "commit:"+request.RequestID,
		run.checkpoint,
		func(ctx context.Context, repos *repository.Repositories) error {
			if err := repos.Contents.BeginCommitSubmission(ctx, repository.BeginCommitSubmissionInput{
				RequestID: request.RequestID, TaskID: run.taskID(), Now: now,
			}); err != nil {
				return err
			}
			return nil
		},
		func(ctx context.Context) error {
			sent = run.advancer.Send(ctx, commit, h.recordCommitEvidence(ctx, run, 1))
			return nil
		})
	if !attempted {
		if errors.Is(err, storagecommit.ErrNotEligible) {
			return taskengine.Wait(model.TaskResumeModeExecute, storagecommit.CommitQueueWaitReason, commitQueueMessage, nil)
		}
		return retryTask(err, "commit_submit_not_started")
	}
	return h.settleFirstSend(ctx, run, target, commit, sent)
}

// settleFirstSend records what the period's first send left behind.
func (h *Handler) settleFirstSend(
	ctx context.Context,
	run commitRun,
	target synapse.DataSetTarget,
	commit storagecommit.Commit,
	sent storagecommit.SendResult,
) taskengine.Result {
	request := run.request
	//exhaustive:enforce
	switch sent.Kind {
	case storagecommit.SendAccepted:
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation",
			"Waiting for batch confirmation", h.submissionSettlement(run, 1, sent.Submission))
	case storagecommit.SendRefused, storagecommit.SendNotSent:
		refused := sent.Kind == storagecommit.SendRefused
		message := errtext.Format(sent.Err)
		dropped := h.droppedCommitMembers(ctx, target, commit)
		h.deps.Logger.Warn("storage provider refused the registration",
			"task_id", run.taskID(), "commit_request_id", request.RequestID, "storage_data_set_id", request.StorageDataSetID,
			"pieces", request.PieceCount, "error", message)
		recordRefusal := func(ctx context.Context, repos *repository.Repositories, availableAt time.Time) error {
			return repos.Contents.ReturnCommitRequestToReady(ctx, repository.ReturnCommitRequestInput{
				RequestID: request.RequestID, TaskID: run.taskID(), Refused: refused,
				SubmitError: message, RetryAt: availableAt,
			})
		}
		return taskengine.RetryInMode(sent.Err, storagecommit.ProviderRejectedWaitReason, model.TaskResumeModeExecute, nil).WithRetrySettlements(func(ctx context.Context, repos *repository.Repositories, availableAt time.Time) error {
			if err := recordRefusal(ctx, repos, availableAt); err != nil {
				return err
			}
			return h.returnDroppedMembers(ctx, repos, run, dropped, availableAt)
		}, func(ctx context.Context, repos *repository.Repositories) error {
			return recordRefusal(ctx, repos, time.Time{})
		})
	case storagecommit.SendUnknown:
		return h.unknownSend(run, 1, sent)
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch send result %d", sent.Kind), "commit_send_invalid", nil)
	}
}

// runSubmittedCommit resolves a request that may be on chain.
func (h *Handler) runSubmittedCommit(ctx context.Context, run commitRun) taskengine.Result {
	request := run.request
	if request.AttentionCode != nil {
		if _, err := storagecommit.ParseAttentionCode(*request.AttentionCode); err != nil {
			// A code this version does not know may mean a later version found
			// something it must not resend past; recovery stops until one that
			// understands it, or an operator, resolves the request.
			return taskengine.Fail(fmt.Errorf("batch requires attention: %w", err), "commit_attention_unknown", nil)
		}
	}
	pieces, result, ok := h.loadCommitPieces(ctx, run)
	if !ok {
		return result
	}
	target, err := h.deps.Resolver.OpenReadyDataSet(ctx, run.binding)
	if err != nil {
		// A send may still land while the data set cannot be reached; past the
		// attention threshold the request is flagged and recovery keeps trying.
		var settlement taskengine.Settlement
		if request.AttentionAt == nil && request.SubmittedAt != nil && time.Since(*request.SubmittedAt) >= storagecommit.DefaultAttentionAfter {
			settlement = h.attentionSettlement(run, storagecommit.AttentionDataSetUnavailable)
		}
		return taskengine.RetryInMode(err, "provider_confirmation", model.TaskResumeModeRecover, settlement)
	}
	commit := storagecommit.Commit{Request: *request, Pieces: pieces, Target: target}
	observation, err := run.advancer.Observe(ctx, commit)
	if err != nil {
		return taskengine.RetryInMode(err, "provider_confirmation", model.TaskResumeModeRecover, nil)
	}
	transferring, stalled := false, []int64(nil)
	if observation.Kind == storagecommit.ObservePending || observation.Kind == storagecommit.ObserveResendDue {
		if _, transferring, stalled, err = h.commitMemberProgress(ctx, run); err != nil {
			return retryTask(errors.Join(err, observation.Cause, observation.Diagnostic), "commit_members_load_failed")
		}
		if len(stalled) > 0 {
			return h.retryStalledMembers(ctx, run, stalled, observation)
		}
	}
	noted := h.observationSettlement(run, observation)
	//exhaustive:enforce
	switch observation.Kind {
	case storagecommit.ObservePending:
		return waitForCommitObservation(observation, noted)
	case storagecommit.ObserveConfirmed:
		return h.confirmCommit(run, target, commit, *observation.Confirmation)
	case storagecommit.ObserveStop:
		return taskengine.Fail(errors.Join(commitAttentionError(request), observation.Diagnostic), string(observation.Attention), noted)
	case storagecommit.ObserveAbandon:
		return h.abandonCommit(run, errors.Join(observation.Cause, observation.Diagnostic))
	case storagecommit.ObserveResendDue:
		// A member the provider dropped cannot be added until it is
		// transferred again; sending before that is refused for nothing.
		if transferring {
			return waitForCommitMembers(noted).WithDiagnostic(observation.Diagnostic)
		}
		resendAt, err := h.commitResendDeadline(ctx, run)
		if err != nil {
			return retryTask(err, "commit_checkpoint_invalid")
		}
		if time.Now().Before(resendAt) {
			return taskengine.WaitUntil(model.TaskResumeModeRecover, resendAt, "provider_confirmation", "Waiting for batch confirmation", noted).WithDiagnostic(observation.Diagnostic)
		}
		if !run.mayExec {
			return taskengine.Wait(model.TaskResumeModeExecute, "safe_to_execute", "Sending the batch again", noted).WithDiagnostic(observation.Diagnostic)
		}
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch observation %d", observation.Kind), "commit_observation_invalid", nil)
	}

	sends := request.Sends + 1
	now := time.Now().UTC().Truncate(time.Microsecond)
	resendAt, err := run.execution.ResendAt(now, sends)
	if err != nil {
		return retryTask(err, "commit_policy_invalid")
	}
	run.checkpoint = commitCheckpoint{ExecutionIdentity: run.identity, RequestID: request.RequestID, Sends: sends, SentAt: now, NextResendAt: resendAt}
	var sent storagecommit.SendResult
	attempted, err := run.execution.WithCheckpointedEffect(ctx, "commit:"+request.RequestID,
		run.checkpoint,
		func(ctx context.Context, repos *repository.Repositories) error {
			if noted != nil {
				if err := noted(ctx, repos); err != nil {
					return err
				}
			}
			if err := repos.Contents.RecordCommitResend(ctx, repository.CommitSendInput{
				RequestID: request.RequestID, TaskID: run.taskID(), Sends: sends, Now: now,
			}); err != nil {
				return err
			}
			return nil
		},
		func(ctx context.Context) error {
			sent = run.advancer.Send(ctx, commit, h.recordCommitEvidence(ctx, run, sends))
			return nil
		})
	if !attempted {
		return taskengine.RetryInMode(err, "provider_confirmation", model.TaskResumeModeRecover, nil)
	}
	//exhaustive:enforce
	switch sent.Kind {
	case storagecommit.SendAccepted:
		return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation",
			"Waiting for batch confirmation", h.submissionSettlement(run, sends, sent.Submission))
	case storagecommit.SendRefused, storagecommit.SendNotSent:
		// Refusing a resend proves only that this send produced nothing; an
		// earlier one can still land. A provider that dropped a piece cannot
		// add it, so that member is transferred again under the same request.
		dropped := h.droppedCommitMembers(ctx, target, commit)
		message := errtext.Format(sent.Err)
		h.deps.Logger.Warn("storage provider refused to resend the registration",
			"task_id", run.taskID(), "commit_request_id", request.RequestID, "dropped_pieces", len(dropped), "error", message)
		recordRefusal := func(ctx context.Context, repos *repository.Repositories) error {
			if err := repos.Contents.RecordCommitSubmitFailure(ctx, repository.CommitSubmitFailureInput{
				CommitSendInput: repository.CommitSendInput{RequestID: request.RequestID, TaskID: run.taskID(), Sends: sends},
				Message:         message,
			}); err != nil {
				return err
			}
			return nil
		}
		return taskengine.RetryInMode(sent.Err, "provider_confirmation", model.TaskResumeModeRecover, nil).WithRetrySettlements(func(ctx context.Context, repos *repository.Repositories, availableAt time.Time) error {
			if err := recordRefusal(ctx, repos); err != nil {
				return err
			}
			return h.returnDroppedMembers(ctx, repos, run, dropped, availableAt)
		}, recordRefusal)
	case storagecommit.SendUnknown:
		return h.unknownSend(run, sends, sent)
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch send result %d", sent.Kind), "commit_send_invalid", nil)
	}
}

func (h *Handler) commitResendDeadline(ctx context.Context, run commitRun) (time.Time, error) {
	request := run.request
	if request.LastSentAt == nil || request.Sends < 1 {
		return time.Time{}, errors.New("submitted batch has no send evidence")
	}
	checkpoint, found, err := taskengine.DecodeCheckpoint[commitCheckpoint](run.execution)
	if err != nil {
		return time.Time{}, err
	}
	if found && checkpoint.RequestID == request.RequestID && checkpoint.Sends == request.Sends &&
		checkpoint.SentAt.Equal(*request.LastSentAt) && !checkpoint.NextResendAt.IsZero() {
		return checkpoint.NextResendAt, nil
	}
	resendAt, err := run.execution.ResendAt(*request.LastSentAt, request.Sends)
	if err != nil {
		return time.Time{}, err
	}
	checkpoint = commitCheckpoint{
		ExecutionIdentity: run.identity,
		RequestID:         request.RequestID, Sends: request.Sends, SentAt: *request.LastSentAt, NextResendAt: resendAt,
	}
	if request.TxHash != nil {
		checkpoint.TxHash = *request.TxHash
	}
	if err := run.execution.WriteCheckpoint(ctx, checkpoint); err != nil {
		return time.Time{}, err
	}
	return resendAt, nil
}

// unknownSend waits on a send whose outcome cannot be told. Recovery reads the
// nonce before anything is sent again.
func (h *Handler) unknownSend(run commitRun, sends int, sent storagecommit.SendResult) taskengine.Result {
	var settlement taskengine.Settlement
	if sent.Submission != nil {
		settlement = h.submissionSettlement(run, sends, sent.Submission)
	} else if sent.Err != nil {
		message := errtext.Format(sent.Err)
		settlement = func(ctx context.Context, repos *repository.Repositories) error {
			return repos.Contents.RecordCommitSubmitFailure(ctx, repository.CommitSubmitFailureInput{
				CommitSendInput: repository.CommitSendInput{RequestID: run.request.RequestID, TaskID: run.taskID(), Sends: sends},
				Message:         message,
			})
		}
	}
	if sent.Err != nil {
		h.deps.Logger.Warn("storage registration submission failed",
			"task_id", run.taskID(), "commit_request_id", run.request.RequestID,
			"storage_data_set_id", run.request.StorageDataSetID, "error", errtext.Format(sent.Err))
		return taskengine.RetryInMode(sent.Err, "provider_confirmation", model.TaskResumeModeRecover, settlement)
	}
	return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Checking batch confirmation", settlement)
}

// recordCommitEvidence keeps the provider's receipt as soon as the SDK
// announces it, under the task's claim.
func (h *Handler) recordCommitEvidence(ctx context.Context, run commitRun, sends int) func(storage.CommitSubmission) {
	return func(submission storage.CommitSubmission) {
		if submission.TransactionID == "" || submission.StatusURL == "" {
			return
		}
		checkpoint := run.checkpoint
		checkpoint.TxHash = submission.TransactionID
		err := run.execution.RecordEffectEvidence(ctx, checkpoint, func(ctx context.Context, repos *repository.Repositories) error {
			return repos.Contents.RecordCommitSubmission(ctx, repository.CommitSubmissionInput{
				CommitSendInput: repository.CommitSendInput{RequestID: run.request.RequestID, TaskID: run.taskID(), Sends: sends},
				TxHash:          submission.TransactionID, StatusURL: submission.StatusURL,
			})
		})
		if err != nil {
			h.deps.Logger.Warn("storage registration receipt could not be recorded",
				"task_id", run.taskID(), "commit_request_id", run.request.RequestID, "error", errtext.Format(err))
		}
	}
}

func (h *Handler) submissionSettlement(run commitRun, sends int, submission *storage.CommitSubmission) taskengine.Settlement {
	if submission == nil || submission.TransactionID == "" || submission.StatusURL == "" {
		return nil
	}
	transactionID, statusURL := submission.TransactionID, submission.StatusURL
	return func(ctx context.Context, repos *repository.Repositories) error {
		checkpoint := run.checkpoint
		checkpoint.TxHash = transactionID
		raw, err := json.Marshal(checkpoint)
		if err != nil {
			return err
		}
		if err := repos.Tasks.WriteCheckpoint(ctx, run.taskID(), run.execution.ClaimGeneration(), raw); err != nil {
			return err
		}
		return repos.Contents.RecordCommitSubmission(ctx, repository.CommitSubmissionInput{
			CommitSendInput: repository.CommitSendInput{RequestID: run.request.RequestID, TaskID: run.taskID(), Sends: sends},
			TxHash:          transactionID, StatusURL: statusURL,
		})
	}
}

// observationSettlement records the evidence an observation retired and the
// attention it raised.
func (h *Handler) observationSettlement(run commitRun, observation storagecommit.Observation) taskengine.Settlement {
	if !observation.DropEvidence && observation.Attention == "" {
		return nil
	}
	return func(ctx context.Context, repos *repository.Repositories) error {
		if observation.DropEvidence && run.request.TxHash != nil {
			if err := repos.Contents.DropCommitEvidence(ctx, run.request.RequestID, run.taskID(),
				"the provider's receipt did not match this batch", time.Now()); err != nil {
				return err
			}
		}
		if observation.Attention != "" {
			return repos.Contents.MarkCommitRequestAttention(ctx, run.request.RequestID, run.taskID(), observation.Attention, time.Now())
		}
		return nil
	}
}

func (h *Handler) attentionSettlement(run commitRun, code storagecommit.AttentionCode) taskengine.Settlement {
	return func(ctx context.Context, repos *repository.Repositories) error {
		return repos.Contents.MarkCommitRequestAttention(ctx, run.request.RequestID, run.taskID(), code, time.Now())
	}
}

// confirmCommit settles a request the chain proved and finishes every member's
// content.
func (h *Handler) confirmCommit(
	run commitRun,
	target synapse.DataSetTarget,
	commit storagecommit.Commit,
	confirmation storagecommit.Confirmation,
) taskengine.Result {
	retrievalURLs := make([]string, len(commit.Pieces))
	for i, pieceCID := range commit.Pieces {
		retrievalURLs[i] = target.PieceURL(pieceCID)
	}
	firstPieceID := idtypes.OnChainIDFromSDK(confirmation.FirstPieceID)
	return taskengine.Complete("Stored data confirmed", func(ctx context.Context, repos *repository.Repositories) error {
		members, err := repos.Contents.ConfirmCommitRequest(ctx, repository.ConfirmCommitRequestInput{
			RequestID: run.request.RequestID, TaskID: run.taskID(),
			ConfirmedTxHash: confirmation.ConfirmedTxHash,
			FirstPieceID:    firstPieceID, RetrievalURLs: retrievalURLs,
		})
		if err != nil {
			return err
		}
		for i := range members {
			if err := h.finishCommittedContent(ctx, repos, &members[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// finishCommittedContent runs what follows one member's commit: the content is
// readable now, independently of which versions point at it.
func (h *Handler) finishCommittedContent(ctx context.Context, repos *repository.Repositories, member *model.StorageCopy) error {
	if err := h.deps.Messenger.Notify(ctx, repos, storagepipeline.ContentCommitted{
		ContentID: member.ContentID, BucketID: member.BucketID,
		IngressCommitted: member.TransferMethod == model.StorageCopyTransferMethodIngress,
	}); err != nil {
		return err
	}
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: member.ContentID, BucketID: member.BucketID,
	}); err != nil {
		return err
	}
	_, refs, err := repos.Contents.FinalizeUploadIfTargetCopiesMet(ctx, repository.NewFinalizeUploadInput(member.ContentID))
	if err != nil {
		return err
	}
	ids := make([]int64, 0, len(refs))
	seen := make(map[int64]struct{}, len(refs))
	for _, ref := range refs {
		if ref.ContentID == nil {
			continue
		}
		if _, exists := seen[*ref.ContentID]; exists {
			continue
		}
		seen[*ref.ContentID] = struct{}{}
		ids = append(ids, *ref.ContentID)
	}
	if len(ids) == 0 {
		return nil
	}
	return h.deps.Messenger.Notify(ctx, repos, storagepipeline.ContentDurabilityReached{ContentIDs: ids})
}

// commitMemberProgress reports whether a member of a sealed request is still
// being transferred, and which members' transfers gave up. Members transfer
// again after the provider drops their pieces.
func (h *Handler) commitMemberProgress(ctx context.Context, run commitRun) (members []repository.CommitRequestMember, transferring bool, stalled []int64, err error) {
	members, err = h.deps.Repositories.Contents.ListCommitRequestMembers(ctx, run.request.RequestID)
	if err != nil {
		return nil, false, nil, err
	}
	for _, member := range members {
		switch {
		case member.Status == model.StorageCopyStatusCommitting:
		case member.Status == model.StorageCopyStatusPending && member.ActiveTaskID == nil:
			stalled = append(stalled, member.ID)
		default:
			if member.ActiveTaskID != nil {
				task, err := h.deps.Repositories.Tasks.GetByID(ctx, *member.ActiveTaskID)
				if err != nil {
					return nil, false, nil, err
				}
				if task != nil && task.Status == model.TaskStatusFailed {
					stalled = append(stalled, member.ID)
					continue
				}
			}
			transferring = true
		}
	}
	return members, transferring, stalled, nil
}

// waitForCommitMembers holds a request, which is only ever sent whole, until
// every member is transferred. settlement records what the caller observed
// meanwhile.
func waitForCommitMembers(settlement taskengine.Settlement) taskengine.Result {
	return taskengine.Wait(model.TaskResumeModeRecover, "commit_members",
		"Waiting for stored data to finish transferring", settlement)
}

// retransferStalledMembers schedules another transfer for each member whose
// transfer gave up. A submitted request may still land, so its members stay
// with it until the chain decides; then runs first.
func (h *Handler) retransferStalledMembers(run commitRun, stalled []int64, then taskengine.Settlement) taskengine.RetrySettlement {
	if len(stalled) == 0 {
		return nil
	}
	return func(ctx context.Context, repos *repository.Repositories, availableAt time.Time) error {
		if then != nil {
			if err := then(ctx, repos); err != nil {
				return err
			}
		}
		at := availableAt
		for _, copyID := range stalled {
			copyRow, err := repos.Contents.GetUploadCopyByID(ctx, copyID)
			if err != nil {
				return err
			}
			if copyRow == nil || copyRow.Status != model.StorageCopyStatusPending ||
				copyRow.CommitRequestID == nil || *copyRow.CommitRequestID != run.request.RequestID {
				continue
			}
			if copyRow.ActiveTaskID != nil {
				if _, err := h.deps.Scheduler.RetryInTransaction(ctx, repos, *copyRow.ActiveTaskID, availableAt); err != nil {
					return err
				}
				continue
			}
			h.deps.Logger.Warn("storage registration member could not be transferred again; trying later",
				"task_id", run.taskID(), "commit_request_id", run.request.RequestID, "copy_id", copyID, "available_at", availableAt)
			failed, err := repos.Tasks.LatestForSubject(ctx, model.TaskSubjectStorageCopy, fmt.Sprint(copyID), model.TaskTypeStorageTransferPlan, model.TaskTypeStorageStore, model.TaskTypeStoragePull)
			if err != nil {
				return err
			}
			var recoveryID int64
			if failed != nil && failed.Status == model.TaskStatusFailed {
				recoveryID = failed.ID
			}
			if err := h.deps.Messenger.Handover(ctx, repos, storagepipeline.StartCopyTransfer{CopyID: copyID, AvailableAt: at, RecoveryTaskID: recoveryID}); err != nil {
				return err
			}
		}
		return nil
	}
}

// resignCommit gives up a request the provider never accepted and that can
// never be sent as signed. Its transferred members are signed again with a new
// nonce; a member whose transfer gave up fails as a lone copy would.
func (h *Handler) resignCommit(run commitRun, reason string) taskengine.Result {
	h.deps.Logger.Warn("storage registration is given up and its pieces signed again",
		"task_id", run.taskID(), "commit_request_id", run.request.RequestID, "storage_data_set_id", run.request.StorageDataSetID,
		"reason", reason)
	return taskengine.Complete("Batch is signed again", func(ctx context.Context, repos *repository.Repositories) error {
		members, err := repos.Contents.AbandonCommitRequest(ctx, repository.AbandonCommitRequestInput{
			RequestID: run.request.RequestID, TaskID: run.taskID(), Reason: reason,
		})
		if err != nil {
			return err
		}
		for i := range members {
			member := &members[i]
			switch {
			case member.Status == model.StorageCopyStatusCommitting || member.Status == model.StorageCopyStatusPieceReady:
				if err := h.queueCommit(ctx, repos, member.ID); err != nil {
					return err
				}
			case member.Status == model.StorageCopyStatusPending && member.ActiveTaskID == nil:
				message := reason
				if member.LastError != nil && *member.LastError != "" {
					message = *member.LastError
				}
				if err := h.deps.Messenger.Handover(ctx, repos, storagepipeline.FailCopy{CopyID: member.ID, Message: message}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// abandonCommit gives up a request its data set can never take and fails its
// members. A member still being transferred settles first.
func (h *Handler) abandonCommit(run commitRun, cause error) taskengine.Result {
	message := "Could not submit the batch. The data set no longer accepts new data."
	if synapse.IsDataSetWriteBlocked(cause) {
		message = "Could not submit the batch. Data set payments ended."
	}
	if cause != nil {
		h.deps.Logger.Warn("data set refused batch", "task_id", run.taskID(), "commit_request_id", run.request.RequestID, "error", errtext.Format(cause))
	}
	return taskengine.Complete(message, h.abandonCommitSettlement(run, message))
}

func (h *Handler) abandonCommitSettlement(run commitRun, reason string) taskengine.Settlement {
	return func(ctx context.Context, repos *repository.Repositories) error {
		members, err := repos.Contents.AbandonCommitRequest(ctx, repository.AbandonCommitRequestInput{
			RequestID: run.request.RequestID, TaskID: run.taskID(), Reason: reason,
		})
		if err != nil {
			return err
		}
		for i := range members {
			member := &members[i]
			if member.Status == model.StorageCopyStatusCommitted || member.Status == model.StorageCopyStatusFailed {
				continue
			}
			if member.ActiveTaskID != nil {
				// Its own transfer task is still running and fails it there.
				continue
			}
			if err := h.deps.Messenger.Handover(ctx, repos, storagepipeline.FailCopy{CopyID: member.ID, Message: reason}); err != nil {
				return err
			}
		}
		return nil
	}
}

// droppedCommitMembers returns the members whose pieces the provider positively
// no longer holds, as Curio does with an upload that joins no data set within
// hours.
func (h *Handler) droppedCommitMembers(ctx context.Context, target synapse.DataSetTarget, commit storagecommit.Commit) []int64 {
	if h.deps.ParkedPieces == nil {
		return nil
	}
	members, err := h.deps.Repositories.Contents.ListCommitRequestMembers(ctx, commit.Request.RequestID)
	if err != nil {
		return nil
	}
	var dropped []int64
	for _, member := range members {
		if member.Status != model.StorageCopyStatusCommitting {
			continue
		}
		pieceCID, err := cid.Parse(member.PieceCID)
		if err != nil {
			continue
		}
		state, err := h.deps.ParkedPieces.FindParkedPiece(ctx, target.ServiceURL(), pieceCID)
		if err == nil && state == synapse.ParkedPieceMissing {
			dropped = append(dropped, member.ID)
		}
	}
	return dropped
}

// returnDroppedMembers sends dropped members back to transfer. They keep
// their positions, so the request is sent whole once they are transferred.
func (h *Handler) returnDroppedMembers(ctx context.Context, repos *repository.Repositories, run commitRun, copyIDs []int64, availableAt time.Time) error {
	if len(copyIDs) == 0 {
		return nil
	}
	if err := repos.Contents.ReturnCommitMembersToTransfer(ctx, run.request.RequestID, run.taskID(), copyIDs, time.Now()); err != nil {
		return err
	}
	for _, copyID := range copyIDs {
		if err := h.deps.Messenger.Handover(ctx, repos, storagepipeline.StartCopyTransfer{CopyID: copyID, AvailableAt: availableAt}); err != nil {
			return err
		}
	}
	return nil
}

// loadCommit opens the request's data set and its signed pieces.
func (h *Handler) loadCommit(ctx context.Context, run commitRun) (synapse.DataSetTarget, storagecommit.Commit, taskengine.Result, bool) {
	pieces, result, ok := h.loadCommitPieces(ctx, run)
	if !ok {
		return nil, storagecommit.Commit{}, result, false
	}
	target, err := h.deps.Resolver.OpenReadyDataSet(ctx, run.binding)
	if err != nil {
		return nil, storagecommit.Commit{}, h.commitTargetUnavailable(err), false
	}
	return target, storagecommit.Commit{Request: *run.request, Pieces: pieces, Target: target}, taskengine.Result{}, true
}

// loadCommitPieces returns the request's signed piece CIDs in position order.
func (h *Handler) loadCommitPieces(ctx context.Context, run commitRun) ([]cid.Cid, taskengine.Result, bool) {
	pieces, err := h.deps.Repositories.Contents.ListCommitRequestPieces(ctx, run.request.RequestID)
	if err != nil {
		return nil, retryTask(err, "commit_pieces_load_failed"), false
	}
	if len(pieces) != run.request.PieceCount {
		return nil, taskengine.Fail(errors.New("batch pieces are incomplete"), "commit_pieces_invalid", nil), false
	}
	cids := make([]cid.Cid, len(pieces))
	for i, piece := range pieces {
		parsed, err := cid.Parse(piece.PieceCID)
		if err != nil {
			return nil, taskengine.Fail(err, "commit_pieces_invalid", nil), false
		}
		cids[i] = parsed
	}
	return cids, taskengine.Result{}, true
}

func (h *Handler) commitTargetUnavailable(err error) taskengine.Result {
	return taskengine.RetryInMode(err, "provider", model.TaskResumeModeRecover, nil)
}

// commitMaxPieces is how many pieces one request to the data set carries.
func (h *Handler) commitMaxPieces(binding *model.StorageDataSet) int {
	if binding == nil || binding.DataSetID == nil {
		return h.deps.CommitMaxPieces
	}
	return storagecommit.MaxPieces(*binding.DataSetID, h.deps.LegacyPieceStorageIDLimit, h.deps.CommitMaxPieces)
}

// queueCommit hands a transferred copy to registration: a signed member wakes
// its request, and any other transferred copy joins a collecting request of its
// data set, starting one when none exists.
func (h *Handler) queueCommit(ctx context.Context, repos *repository.Repositories, copyID int64) error {
	if h.deps.Scheduler == nil {
		return errors.New("task service is unavailable")
	}
	copyRow, err := repos.Contents.GetUploadCopyByID(ctx, copyID)
	if err != nil {
		return err
	}
	if copyRow == nil {
		return repository.ErrNotFound
	}
	if copyRow.CommitRequestID != nil {
		return repos.Contents.WakeCommitRequestTask(ctx, *copyRow.CommitRequestID)
	}
	if copyRow.Status != model.StorageCopyStatusPieceReady {
		return nil
	}
	binding, err := repos.Contents.GetDataSetBindingByID(ctx, copyRow.StorageDataSetID)
	if err != nil {
		return err
	}
	maxPieces := h.commitMaxPieces(binding)
	requestID, members, err := repos.Contents.JoinCollectingCommitRequest(ctx, repository.JoinCommitRequestInput{
		CopyID: copyRow.ID, StorageDataSetID: copyRow.StorageDataSetID,
	})
	if err == nil {
		if members >= maxPieces {
			return repos.Contents.WakeCollectingCommitTask(ctx, requestID)
		}
		if h.deps.CommitSealOnCachePressure && pressureActive(h.deps.Pressure) {
			return repos.Contents.WakeCollectingCommitTask(ctx, requestID)
		}
		return nil
	}
	if !errors.Is(err, repository.ErrNotFound) {
		return err
	}
	requestID, err = storagecommit.NewRequestID()
	if err != nil {
		return err
	}
	taskID, err := h.enqueueCommitTask(ctx, repos, requestID, copyRow.StorageDataSetID, time.Time{})
	if err != nil {
		return err
	}
	return repos.Contents.CreateCollectingCommitRequest(ctx, repository.CreateCommitRequestInput{
		RequestID: requestID, TaskID: taskID, StorageDataSetID: copyRow.StorageDataSetID, CopyIDs: []int64{copyRow.ID},
	})
}

// enqueueCommitTask creates the task that drives a request, runnable from
// availableAt (now when zero).
func (h *Handler) enqueueCommitTask(ctx context.Context, repos *repository.Repositories, requestID string, dataSetID int64, availableAt time.Time) (int64, error) {
	if h.deps.Scheduler == nil {
		return 0, errors.New("task service is unavailable")
	}
	binding, err := repos.Contents.GetDataSetBindingByID(ctx, dataSetID)
	if err != nil {
		return 0, err
	}
	identity, err := bindingtask.RecordedIdentity(ctx, repos, binding)
	if err != nil {
		return 0, err
	}
	taskRow, _, err := h.deps.Scheduler.EnqueueInTransaction(ctx, repos, taskengine.EnqueueRequest{
		Type:        model.TaskTypeStorageCommit,
		Input:       storagepipeline.CommitRequestInput{RequestID: requestID, ExecutionIdentity: identity},
		AvailableAt: availableAt,
	})
	if err != nil {
		return 0, err
	}
	return taskRow.ID, nil
}

// commitAttentionError names why a registration stopped, including the
// provider's reply when the submission failed there.
func commitAttentionError(request *storagecommit.Request) error {
	if request != nil && request.SubmitError != nil && *request.SubmitError != "" {
		return fmt.Errorf("batch requires attention: %s", *request.SubmitError)
	}
	return errors.New("batch requires attention")
}

func waitForCommitObservation(observation storagecommit.Observation, noted taskengine.Settlement) taskengine.Result {
	if observation.Cause != nil {
		return taskengine.RetryInMode(errors.Join(observation.Cause, observation.Diagnostic), "provider_confirmation", model.TaskResumeModeRecover, noted)
	}
	return taskengine.WaitForObservation(model.TaskResumeModeRecover, "provider_confirmation", "Waiting for batch confirmation", noted).WithDiagnostic(observation.Diagnostic)
}

func (h *Handler) retryStalledMembers(ctx context.Context, run commitRun, stalled []int64, observation storagecommit.Observation) taskengine.Result {
	observed := h.observationSettlement(run, observation)
	diagnostic := errors.Join(observation.Cause, observation.Diagnostic)
	paymentTerminated := false
	for _, copyID := range stalled {
		copyRow, err := h.deps.Repositories.Contents.GetUploadCopyByID(ctx, copyID)
		if err != nil {
			return retryTask(errors.Join(err, diagnostic), "commit_member_recovery_load_failed")
		}
		if copyRow == nil {
			continue
		}
		var source *model.Task
		if copyRow.ActiveTaskID != nil {
			source, err = h.deps.Repositories.Tasks.GetByID(ctx, *copyRow.ActiveTaskID)
		} else {
			source, err = h.deps.Repositories.Tasks.LatestForSubject(ctx, model.TaskSubjectStorageCopy, fmt.Sprint(copyID), model.TaskTypeStorageTransferPlan, model.TaskTypeStorageStore, model.TaskTypeStoragePull)
		}
		if err != nil {
			return retryTask(errors.Join(err, diagnostic), "commit_member_recovery_load_failed")
		}
		if source == nil || source.FailureReason == nil || !storagepipeline.AutomaticRetryBlocked(*source.FailureReason) {
			continue
		}
		if *source.FailureReason != storagepull.FailurePaymentTerminated {
			return taskengine.Fail(errors.Join(errors.New("batch member requires manual recovery"), diagnostic), "commit_member_recovery_blocked", observed)
		}
		paymentTerminated = true
	}
	if paymentTerminated {
		// A refused pull says nothing about an earlier submission of the batch.
		if run.request.Status == storagecommit.RequestStatusReady {
			return h.checkPaymentBlockedCommit(ctx, run)
		}
		if observation.Kind == storagecommit.ObservePending {
			return waitForCommitObservation(observation, observed)
		}
		if diagnostic != nil {
			return taskengine.RetryInMode(diagnostic, "provider_confirmation", model.TaskResumeModeRecover, observed)
		}
		return taskengine.Fail(errors.New("batch member requires manual recovery"), "commit_member_recovery_blocked", observed)
	}
	canResign := run.request.Status == storagecommit.RequestStatusReady && run.request.Sends == 0 && run.request.TxHash == nil
	if canResign && run.execution.RetryCount()+1 >= run.execution.Policy().MaxAttempts {
		return h.giveUpUnacceptedCommit(ctx, run)
	}
	for _, copyID := range stalled {
		copyRow, err := h.deps.Repositories.Contents.GetUploadCopyByID(ctx, copyID)
		if err != nil {
			return retryTask(errors.Join(err, diagnostic), "commit_member_recovery_load_failed")
		}
		if copyRow == nil || copyRow.ActiveTaskID == nil {
			continue
		}
		source, err := h.deps.Repositories.Tasks.GetByID(ctx, *copyRow.ActiveTaskID)
		if err != nil {
			return retryTask(errors.Join(err, diagnostic), "commit_member_recovery_load_failed")
		}
		eligible := false
		if h.deps.RetryPolicy != nil {
			eligible, err = h.deps.RetryPolicy.RetryableContext(ctx, source)
			if err != nil {
				return retryTask(errors.Join(err, diagnostic), "commit_member_recovery_check_failed")
			}
		}
		if !eligible {
			if canResign {
				return h.giveUpUnacceptedCommit(ctx, run)
			}
			return taskengine.Fail(errors.Join(errors.New("batch member cannot be recovered safely"), diagnostic), "commit_member_recovery_blocked", observed)
		}
	}
	return taskengine.RetryInMode(errors.Join(errors.New("batch member transfer failed"), diagnostic), "commit_member_retry", model.TaskResumeModeRecover, nil).WithRetrySettlements(h.retransferStalledMembers(run, stalled, observed), observed)
}

func (h *Handler) checkPaymentBlockedCommit(ctx context.Context, run commitRun) taskengine.Result {
	target, commit, result, ok := h.loadCommit(ctx, run)
	if !ok {
		return result
	}
	prepared := run.advancer.Prepare(ctx, commit)
	//exhaustive:enforce
	switch prepared.Outcome {
	case storagecommit.PrepareConfirmed:
		return h.confirmCommit(run, target, commit, storagecommit.Confirmation{FirstPieceID: prepared.Proof.FirstPieceID})
	case storagecommit.PrepareAbandon:
		return h.abandonCommit(run, prepared.Cause)
	case storagecommit.PrepareRetry:
		return taskengine.RetryInMode(prepared.Cause, "dataset", model.TaskResumeModeRecover, nil)
	case storagecommit.PrepareConflict:
		return taskengine.Fail(errors.New("batch evidence conflicts with the chain"), "commit_member_recovery_blocked", nil)
	case storagecommit.PrepareSend:
		return taskengine.Fail(errors.New("batch member requires manual recovery"), "commit_member_recovery_blocked", nil)
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch check %d", prepared.Outcome), "commit_prepare_invalid", nil)
	}
}

func (h *Handler) giveUpUnacceptedCommit(ctx context.Context, run commitRun) taskengine.Result {
	target, commit, result, ok := h.loadCommit(ctx, run)
	if !ok {
		return result
	}
	proof, err := run.advancer.Prove(ctx, commit)
	if err != nil {
		return retryTask(err, "commit_member_proof_failed")
	}
	//exhaustive:enforce
	switch proof.Outcome {
	case storagecommit.ProofLanded:
		return h.confirmCommit(run, target, commit, storagecommit.Confirmation{FirstPieceID: proof.FirstPieceID})
	case storagecommit.ProofUnused:
		return h.resignCommit(run, "a member could not be transferred again; the other pieces are signed again")
	case storagecommit.ProofConflict:
		return taskengine.Fail(errors.New("batch evidence conflicts with the chain"), "commit_member_recovery_blocked", nil)
	default:
		return taskengine.Fail(fmt.Errorf("unknown batch proof %d", proof.Outcome), "commit_proof_invalid", nil)
	}
}
