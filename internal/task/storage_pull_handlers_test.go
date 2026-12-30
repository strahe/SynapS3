package task_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/testwait"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

func pullStatusResult(request storage.PullRequest, status storage.PullStatus) *storage.PullResult {
	result := &storage.PullResult{Status: status}
	for _, pieceCID := range request.Pieces {
		result.Pieces = append(result.Pieces, storage.PullPieceResult{PieceCID: pieceCID, Status: status})
	}
	return result
}

func TestPullSubmissionOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name        string
		status      storage.PullStatus
		overall     storage.PullStatus
		state       synapse.ParkedPieceState
		nilResult   bool
		omitPiece   bool
		wrongPiece  bool
		duplicate   bool
		completed   bool
		statusError bool
		wantStatus  model.TaskStatus
		wantFailure string
	}{
		{name: "pending", status: storage.PullStatusPending, wantStatus: model.TaskStatusPending},
		{name: "in progress", status: storage.PullStatusInProgress, wantStatus: model.TaskStatusPending},
		{name: "retrying", status: storage.PullStatusRetrying, wantStatus: model.TaskStatusPending},
		{name: "complete but processing", completed: true, status: storage.PullStatusComplete, state: synapse.ParkedPieceProcessing, wantStatus: model.TaskStatusPending},
		{name: "complete after piece GC", status: storage.PullStatusComplete, state: synapse.ParkedPieceMissing, wantStatus: model.TaskStatusFailed, wantFailure: "pull_failed"},
		{name: "overall complete with requested piece failed", status: storage.PullStatusFailed, overall: storage.PullStatusComplete, wantStatus: model.TaskStatusFailed, wantFailure: "pull_failed"},
		{name: "nil result", nilResult: true, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
		{name: "terminal without requested piece", status: storage.PullStatusComplete, omitPiece: true, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
		{name: "duplicate piece", status: storage.PullStatusComplete, duplicate: true, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
		{name: "overall pending with ready piece", status: storage.PullStatusComplete, overall: storage.PullStatusPending, state: synapse.ParkedPieceReady, wantStatus: model.TaskStatusCompleted},
		{name: "overall pending with completed piece", status: storage.PullStatusComplete, overall: storage.PullStatusPending, state: synapse.ParkedPieceProcessing, wantStatus: model.TaskStatusPending},
		{name: "overall in progress with missing completed piece", status: storage.PullStatusComplete, overall: storage.PullStatusInProgress, state: synapse.ParkedPieceMissing, wantStatus: model.TaskStatusFailed, wantFailure: "pull_failed"},
		{name: "wrong piece", status: storage.PullStatusComplete, wrongPiece: true, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
		{name: "conflicting terminal statuses", status: storage.PullStatusComplete, overall: storage.PullStatusFailed, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
		{name: "piece query failed", completed: true, status: storage.PullStatusComplete, statusError: true, wantStatus: model.TaskStatusFailed, wantFailure: "attempts_exhausted"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			limit := 0
			var queries atomic.Int64
			var submissionContext context.Context
			otherCID := testPieceCID(t, "other pull piece")
			runtime, pipeline, row := newPullTask(t, func(ctx context.Context, request storage.PullRequest) (*storage.PullResult, error) {
				submissionContext = ctx
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 30*time.Second {
					t.Errorf("pull submission has no 30-second bound")
				}
				if tt.nilResult {
					return nil, nil
				}
				result := pullStatusResult(request, tt.status)
				if tt.overall != "" {
					result.Status = tt.overall
				}
				if tt.omitPiece {
					result.Pieces = nil
				}
				if tt.duplicate {
					result.Pieces = append(result.Pieces, result.Pieces[0])
				}
				if tt.wrongPiece {
					result.Pieces[0].PieceCID = otherCID
				}
				return result, nil
			}, parkedPieceCheckerFunc(func(ctx context.Context, _ string, _ cid.Cid) (synapse.ParkedPieceState, error) {
				queries.Add(1)
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 4*time.Second || ctx.Err() != nil || submissionContext.Err() == nil {
					t.Errorf("piece query did not use a fresh 4-second context")
				}
				if tt.statusError {
					return "", errors.New("piece query disconnected")
				}
				return tt.state, nil
			}), &limit)
			if tt.state == synapse.ParkedPieceReady {
				addPullVersion(t, runtime, pipeline)
			}
			result := runOneStorageTask(t, runtime, row, tt.wantStatus)
			if tt.wantFailure != "" && (result.FailureReason == nil || *result.FailureReason != tt.wantFailure) {
				t.Fatalf("failure = %#v, want %s", result, tt.wantFailure)
			}
			if tt.wantStatus == model.TaskStatusPending && (result.ResumeMode != model.TaskResumeModeRecover || result.RetryCount != 0) {
				t.Fatalf("pending pull = %#v, want recovery without retry consumption", result)
			}
			copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tt.wantStatus == model.TaskStatusCompleted {
				if copyRow.Status != model.StorageCopyStatusPieceReady || copyRow.CommitRequestID == nil || queries.Load() != 1 {
					t.Fatalf("ready piece was not handed to commit: %+v", copyRow)
				}
				return
			}
			protected := tt.wantStatus == model.TaskStatusPending || tt.wantFailure == "attempts_exhausted"
			attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), pipeline.target.ContentID, pipeline.target.StorageDataSetID)
			if protected {
				if err != nil || (attempt.ProviderCompletedAt != nil) != tt.completed || attempt.ResolvedAt != nil || copyRow.Status != model.StorageCopyStatusPending || copyRow.ActiveTaskID == nil || *copyRow.ActiveTaskID != row.ID {
					t.Fatalf("protected outcome = %#v, %#v, %v", copyRow, attempt, err)
				}
			} else if !errors.Is(err, repository.ErrNotFound) || copyRow.Status != model.StorageCopyStatusFailed || copyRow.ActiveTaskID != nil {
				t.Fatalf("confirmed failure = %#v, %#v, %v", copyRow, attempt, err)
			}
			wantQueries := int64(0)
			if tt.state != "" || tt.statusError {
				wantQueries = 1
			}
			if queries.Load() != wantQueries {
				t.Fatalf("piece queries = %d, want %d", queries.Load(), wantQueries)
			}
			if count, err := runtime.db.NewSelect().Model((*storagecommit.Request)(nil)).Where("storage_data_set_id = ?", pipeline.targetSet.ID).Count(t.Context()); err != nil || count != 0 {
				t.Fatalf("Commit requests before readiness = %d, %v", count, err)
			}
		})
	}
}

func TestPullQueueFullRetainsRequestAndRetryAfter(t *testing.T) {
	for _, retryAfter := range []time.Duration{2 * time.Minute, 0, -time.Second} {
		t.Run(retryAfter.String(), func(t *testing.T) {
			limit := 2
			var calls atomic.Int64
			var firstExtra, firstSource, firstCID string
			runtime, pipeline, row := newPullTask(t, func(ctx context.Context, request storage.PullRequest) (*storage.PullResult, error) {
				call := calls.Add(1)
				if call == 1 {
					firstExtra, firstSource, firstCID = hex.EncodeToString(request.ExtraData), request.From(request.Pieces[0]), request.Pieces[0].String()
				} else if firstExtra != hex.EncodeToString(request.ExtraData) || firstSource != request.From(request.Pieces[0]) || firstCID != request.Pieces[0].String() {
					t.Error("queue-full replay changed the request")
				}
				if call > 8 {
					return pullStatusResult(request, storage.PullStatusPending), nil
				}
				err := fmt.Errorf("submit pull: %w", errors.Join(pdp.ErrPullQueueFull, &pdp.HTTPError{StatusCode: 429, RetryAfter: retryAfter}, io.ErrUnexpectedEOF))
				return nil, synapse.NormalizeProviderOperationError(ctx, err)
			}, nil, &limit)
			before := time.Now()
			waiting := runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			delay := retryAfter
			if delay <= 0 {
				delay = handlerTestPollInterval
			}
			if waiting.WaitReason == nil || *waiting.WaitReason != storagepull.WaitQueueFull || waiting.RetryCount != 0 || waiting.ResumeMode != model.TaskResumeModeRecover ||
				waiting.AvailableAt.Before(before.Add(delay)) || waiting.AvailableAt.After(time.Now().Add(delay)) {
				t.Fatalf("queue-full wait = %#v", waiting)
			}
			var operation model.TaskRuntime
			if err := json.Unmarshal(waiting.Runtime, &operation); err != nil || operation.OperationKey != "" || operation.OperationStartedAt != nil || operation.LastAdmittedAttempt != 0 {
				t.Fatalf("rejected request retained an external operation: %#v, error=%v", operation, err)
			}
			attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), pipeline.target.ContentID, pipeline.target.StorageDataSetID)
			if err != nil {
				t.Fatal(err)
			}
			if woken, err := runtime.repos.Tasks.WakePendingOfTypes(t.Context(), []int64{row.ID}, []model.TaskType{model.TaskTypeStoragePull}, []string{storagepull.WaitQueueFull}); err != nil || woken != 0 {
				t.Fatalf("early queue-full wake = %d, %v", woken, err)
			}
			for step := 0; retryAfter > 0 && step < 2; step++ {
				if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(-time.Second)).Where("id = ?", row.ID).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
				waiting = runOneStorageTask(t, runtime, waiting, model.TaskStatusPending)
				if waiting.RetryCount != 0 || calls.Load() != 1 || (step == 0 && waiting.ResumeMode != model.TaskResumeModeExecute) {
					t.Fatalf("early queue-full wake changed the request or budget: count=%d calls=%d mode=%s", waiting.RetryCount, calls.Load(), waiting.ResumeMode)
				}
			}
			for call := int64(2); call <= 9; call++ {
				expirePullQueueDeadline(t, runtime, waiting)
				for step := 0; step < 4 && calls.Load() < call; step++ {
					if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(-time.Second)).Where("id = ?", row.ID).Exec(t.Context()); err != nil {
						t.Fatal(err)
					}
					waiting = runOneStorageTask(t, runtime, waiting, model.TaskStatusPending)
				}
				if calls.Load() != call {
					t.Fatalf("queue-full replay did not submit: want=%d calls=%d task=%#v", call, calls.Load(), waiting)
				}
			}
			replayed, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), pipeline.target.ContentID, pipeline.target.StorageDataSetID)
			if err != nil || calls.Load() != 9 || replayed.AttemptID != attempt.AttemptID || !replayed.AttemptedAt.Equal(attempt.AttemptedAt) || waiting.RetryCount != 0 || waiting.WaitReason == nil || *waiting.WaitReason != "provider_confirmation" {
				t.Fatalf("queue-full replay = %#v, %#v, %v; calls=%d", attempt, replayed, err, calls.Load())
			}
		})
	}
}

func expirePullQueueDeadline(t *testing.T, runtime handlerTestRuntime, row *model.Task) {
	t.Helper()
	var checkpoint map[string]json.RawMessage
	if err := json.Unmarshal(row.Checkpoint, &checkpoint); err != nil {
		t.Fatal(err)
	}
	expired, err := json.Marshal(time.Now().UTC().Add(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	checkpoint["next_request_at"] = expired
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("checkpoint_json = ?", json.RawMessage(raw)).Where("id = ?", row.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPullPendingMissingPieceStillObservesProviderFailure(t *testing.T) {
	limit := 0
	var calls, queries atomic.Int64
	var firstExtra, firstSource, firstCID string
	runtime, pipeline, row := newPullTask(t, func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
		call := calls.Add(1)
		if call == 1 {
			firstExtra, firstSource, firstCID = hex.EncodeToString(request.ExtraData), request.From(request.Pieces[0]), request.Pieces[0].String()
		} else if firstExtra != hex.EncodeToString(request.ExtraData) || firstSource != request.From(request.Pieces[0]) || firstCID != request.Pieces[0].String() {
			t.Error("pending pull replay changed the request")
		}
		status := storage.PullStatusPending
		if call == 3 {
			status = storage.PullStatusFailed
		}
		return pullStatusResult(request, status), nil
	}, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
		queries.Add(1)
		return synapse.ParkedPieceMissing, nil
	}), &limit)
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), pipeline.target.ContentID, pipeline.target.StorageDataSetID)
	if err != nil {
		t.Fatal(err)
	}
	for step := range 2 {
		if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(-time.Second)).Where("id = ?", row.ID).Exec(t.Context()); err != nil {
			t.Fatal(err)
		}
		status := model.TaskStatusPending
		if step == 1 {
			status = model.TaskStatusFailed
		}
		row = runOneStorageTask(t, runtime, row, status)
		if row.RetryCount != 0 {
			t.Fatalf("provider waiting consumed retries: %#v", row)
		}
		if step == 0 && (row.ResumeMode != model.TaskResumeModeRecover || calls.Load() != 2) {
			t.Fatalf("recovery submitted a request: %#v, calls=%d", row, calls.Load())
		}
	}
	resolved, err := runtime.repos.Contents.GetPullAttempt(t.Context(), attempt.AttemptID, attempt.ContentID, attempt.StorageDataSetID)
	if err != nil || resolved.ResolvedAt == nil || resolved.Status != storagepull.AttemptStatusAbandoned ||
		row.FailureReason == nil || *row.FailureReason != "pull_failed" || calls.Load() != 3 || queries.Load() != 0 {
		t.Fatalf("pending pull did not settle its confirmed failure: %#v, %#v, %v; calls=%d, queries=%d", row, resolved, err, calls.Load(), queries.Load())
	}
	copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
	if err != nil || copyRow.ActiveTaskID != nil || copyRow.Status != model.StorageCopyStatusFailed {
		t.Fatalf("confirmed failure retained the transfer owner: %#v, %v", copyRow, err)
	}
}

type pullEvidenceFailureRepository struct {
	repository.StorageContentRepository
	stage     string
	remaining atomic.Int64
}

func (r *pullEvidenceFailureRepository) fail(stage string) error {
	if r.stage == stage && r.remaining.Add(-1) >= 0 {
		return errors.New("injected pull evidence read failure")
	}
	return nil
}

func (r *pullEvidenceFailureRepository) AuthorizeCopyTask(ctx context.Context, copyID, generation, taskID, claimGeneration int64) (*model.StorageCopy, error) {
	if err := r.fail("authorization"); err != nil {
		return nil, err
	}
	return r.StorageContentRepository.AuthorizeCopyTask(ctx, copyID, generation, taskID, claimGeneration)
}

func (r *pullEvidenceFailureRepository) GetPullAttempt(ctx context.Context, attemptID string, contentID, dataSetID int64) (*storagepull.Attempt, error) {
	if err := r.fail("attempt"); err != nil {
		return nil, err
	}
	return r.StorageContentRepository.GetPullAttempt(ctx, attemptID, contentID, dataSetID)
}

func (r *pullEvidenceFailureRepository) GetUnresolvedPullAttempt(ctx context.Context, contentID, dataSetID int64) (*storagepull.Attempt, error) {
	if err := r.fail("attempt"); err != nil {
		return nil, err
	}
	return r.StorageContentRepository.GetUnresolvedPullAttempt(ctx, contentID, dataSetID)
}

func TestPullEvidenceFailuresPreserveRecovery(t *testing.T) {
	for _, stage := range []string{"authorization", "attempt"} {
		for _, attempted := range []bool{false, true} {
			for _, exhausted := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/attempted=%v/exhausted=%v", stage, attempted, exhausted), func(t *testing.T) {
					limit := 1
					var calls atomic.Int64
					runtime, pipeline, row := newPullTask(t, func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
						calls.Add(1)
						return pullStatusResult(request, storage.PullStatusPending), nil
					}, nil, &limit)
					if attempted {
						row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
					}
					before := row
					faults := &pullEvidenceFailureRepository{StorageContentRepository: runtime.repos.Contents, stage: stage}
					failures := int64(1)
					if exhausted {
						failures++
					}
					faults.remaining.Store(failures)
					runtime.repos.Contents = faults
					wakeTask(t, runtime, row.ID)
					row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
					if row.RetryCount != 1 || row.ResumeMode != model.TaskResumeModeRecover || !bytes.Equal(row.Checkpoint, before.Checkpoint) {
						t.Fatalf("evidence failure changed recovery state: %#v", row)
					}
					if exhausted {
						row = runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
						if row.FailureReason == nil || *row.FailureReason != "attempts_exhausted" || !handlerTaskRetryable(t, runtime, row) {
							t.Fatalf("blocked recovery = %#v", row)
						}
						source := row
						var err error
						row, err = runtime.service.Retry(t.Context(), source.ID)
						if err != nil {
							t.Fatal(err)
						}
						if row.ID == source.ID || row.RetryOfTaskID == nil || *row.RetryOfTaskID != source.ID ||
							row.RetryCount != 0 || row.ResumeMode != model.TaskResumeModeRecover || !bytes.Equal(row.Checkpoint, source.Checkpoint) {
							t.Fatalf("manual retry lost recovery evidence: %#v", row)
						}
						stored, err := runtime.repos.Tasks.GetByID(t.Context(), source.ID)
						if err != nil || stored.Status != model.TaskStatusFailed || stored.RetryCount != source.RetryCount ||
							stored.SupersededAt == nil || !bytes.Equal(stored.Checkpoint, source.Checkpoint) {
							t.Fatalf("retry changed the original execution: %#v, %v", stored, err)
						}
					}
					wantCalls := int64(0)
					if attempted {
						wantCalls = 1
					}
					if calls.Load() != wantCalls {
						t.Fatalf("evidence failure reached provider: calls=%d, want=%d", calls.Load(), wantCalls)
					}
					copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
					if err != nil || copyRow.ActiveTaskID == nil || *copyRow.ActiveTaskID != row.ID || copyRow.Status != model.StorageCopyStatusPending {
						t.Fatalf("blocked recovery lost its owner: %#v, %v", copyRow, err)
					}
					resumed := runOneStorageTask(t, runtime, row, model.TaskStatusPending)
					if !attempted && (resumed.ResumeMode != model.TaskResumeModeExecute || calls.Load() != 0) {
						t.Fatalf("recovery sent a request without first returning to execute: %#v, calls=%d", resumed, calls.Load())
					}
					if attempted {
						attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), pipeline.target.ContentID, pipeline.target.StorageDataSetID)
						if err != nil || attempt.ResolvedAt != nil || !bytes.Equal(resumed.Checkpoint, before.Checkpoint) {
							t.Fatalf("resumed pull lost unresolved evidence: %#v, %v", attempt, err)
						}
					}
				})
			}
		}
	}
}

type pullSlotProbe struct {
	called chan struct{}
}

func (p *pullSlotProbe) Definition() taskengine.Definition {
	return taskengine.Definition{Type: "pull_slot_probe", InputVersion: 1, Policy: taskengine.ExecutionPolicy{MaxAttempts: 6, Backoff: taskengine.DefaultBackoffPolicy()}, WorkStart: taskengine.WorkStartOnEffect, Codec: taskengine.StrictJSONCodec(func(*struct{}) error { return nil }), Identity: func(json.RawMessage) (taskengine.Identity, error) {
		return taskengine.Identity{SubjectType: "test", SubjectKey: "probe"}, nil
	}}
}

func (p *pullSlotProbe) Execute(ctx context.Context, execution taskengine.Execution) taskengine.Result {
	close(p.called)
	return taskengine.Complete("", nil)
}

func (p *pullSlotProbe) Recover(context.Context, taskengine.Execution) taskengine.Result {
	return taskengine.Fail(errors.New("probe unexpectedly recovered"), "probe_failed", nil)
}

func TestPullWaitReleasesExecutionSlot(t *testing.T) {
	for _, queueFull := range []bool{false, true} {
		t.Run(fmt.Sprintf("queue full=%v", queueFull), func(t *testing.T) {
			probe := &pullSlotProbe{called: make(chan struct{})}
			client := &testutil.MockStorageClient{}
			target := &testutil.MockStorageTarget{
				PresignForCommitFunc: func(context.Context, []storage.PieceInput) ([]byte, error) { return testutil.CommitExtraData(7), nil },
				SubmitPullFunc: func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
					if queueFull {
						return nil, pdp.ErrPullQueueFull
					}
					return pullStatusResult(request, storage.PullStatusPending), nil
				},
			}
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
				storage: client, policy: cache.EvictionPolicyNone,
				extraHandlers: []taskengine.Handler{probe},
			})
			pipeline := seedCopyPipeline(t, runtime, model.StorageCopyStatusPending)
			target.ProviderIDValue, target.ClientDataSetIDValue = pipeline.targetSet.ProviderID.SDK(), pipeline.targetClient
			dataSetID := pipeline.targetSet.DataSetID.SDK()
			target.DataSetIDValue = &dataSetID
			client.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
				return target, nil
			}
			row := bindCopyTask(t, runtime, pipeline.target, model.TaskTypeStoragePull)
			engine := newTestEngine(t, runtime, testEngineOptions{})
			cancel, done := runEngine(t, engine)
			defer stopHandlerEngine(t, cancel, done)
			awaitTransition(t, runtime, row.ID, func(row *model.Task) bool {
				return row.Status == model.TaskStatusPending && (row.WaitReason != nil || row.FailureReason != nil)
			})
			probeTask, _, err := runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{Type: "pull_slot_probe", Input: struct{}{}})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-probe.called:
			case <-time.After(testwait.Timeout):
				t.Fatal("waiting pull retained the sole execution slot")
			}
			awaitTask(t, runtime, probeTask.ID, model.TaskStatusCompleted)
		})
	}
}

func TestPullCopiesJoinOneBatchWithIndependentAuthorizations(t *testing.T) {
	client := &testutil.MockStorageClient{}
	nonces := &testutil.MockCommitNonces{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
		storage: client, policy: cache.EvictionPolicyNone, commitNonces: nonces,
		parkedPieces: parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
			return synapse.ParkedPieceReady, nil
		}),
	})
	pipeline := seedCopyPipeline(t, runtime, model.StorageCopyStatusPending)
	copies := []*model.StorageCopy{pipeline.target}
	for i := range 2 {
		content := pipeline.upload
		if i == 1 {
			var err error
			content, err = runtime.repos.Contents.EnsureContent(t.Context(), repository.EnsureContentInput{
				BucketID: pipeline.upload.BucketID, ContentSize: 128, RequestedCopies: 2,
				Checksum: testutil.StorageChecksum("second-pull-batch-member"),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := runtime.repos.Contents.CreateUploadCopiesForBindings(t.Context(), content.ID, []repository.UploadCopyBindingInput{
				{StorageDataSetID: pipeline.source.StorageDataSetID, CopyIndex: 0, ProviderID: pipeline.source.ProviderID, TransferMethod: model.StorageCopyTransferMethodIngress},
				{StorageDataSetID: pipeline.target.StorageDataSetID, CopyIndex: 1, ProviderID: pipeline.target.ProviderID, TransferMethod: model.StorageCopyTransferMethodPeerPull},
			}); err != nil {
				t.Fatal(err)
			}
			rows, err := runtime.repos.Contents.ListCopies(t.Context(), content.ID)
			if err != nil {
				t.Fatal(err)
			}
			pieceCID := testPieceCID(t, "second-pull-batch-member")
			pieceID := testOnChainID(t, 9001)
			testutil.CommitStorageCopy(t, runtime.db, runtime.repos, testutil.CommitCopyInput{
				StorageCopyID: rows[0].ID, ContentID: content.ID, CopyIndex: 0, PieceCID: pieceCID.String(),
				PieceID: &pieceID, RetrievalURL: "https://source.example/piece/" + pieceCID.String(),
			})
			copies = append(copies, &rows[1])
		}
		version := &model.ObjectVersion{
			VersionID: model.NewVersionID(), BucketID: content.BucketID, Key: fmt.Sprintf("pull-batch-%d", i),
			ContentID: &content.ID, Size: content.ContentSize, ETag: fmt.Sprint(i), ContentType: "application/octet-stream",
		}
		if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(t.Context(), version); err != nil {
			t.Fatal(err)
		}
	}
	provider := newRegistrationProvider(t, pipeline.targetSet.ProviderID.SDK(), pipeline.targetSet.DataSetID.SDK(), pipeline.targetClient, nonces)
	var pulls [][]byte
	provider.target.SubmitPullFunc = func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
		if len(request.Pieces) != 1 {
			t.Errorf("Pull members = %d, want 1", len(request.Pieces))
		}
		copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copies[len(pulls)].ID)
		if err != nil || copyRow.CommitRequestID != nil {
			t.Errorf("copy before Pull = %#v, %v, want no Commit membership", copyRow, err)
		}
		pulls = append(pulls, append([]byte(nil), request.ExtraData...))
		return pullStatusResult(request, storage.PullStatusComplete), nil
	}
	client.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
		return provider.target, nil
	}
	var tasks []*model.Task
	for _, copyRow := range copies {
		tasks = append(tasks, bindCopyTask(t, runtime, copyRow, model.TaskTypeStoragePull))
	}
	limitedRepos := *runtime.repos
	limitedRepos.Tasks = &limitedClaimRepository{TaskRepository: runtime.repos.Tasks, maximum: 2}
	engine := newTestEngine(t, runtime, testEngineOptions{repos: &limitedRepos})
	cancel, done := runEngine(t, engine)
	for _, row := range tasks {
		awaitTask(t, runtime, row.ID, model.TaskStatusCompleted)
	}
	stopHandlerEngine(t, cancel, done)
	var requestID string
	for _, copyRow := range copies {
		ready, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
		if err != nil || ready.CommitRequestID == nil || ready.CommitSealed() || ready.Status != model.StorageCopyStatusPieceReady {
			t.Fatalf("copy after Pull = %#v, %v", ready, err)
		}
		if requestID != "" && requestID != *ready.CommitRequestID {
			t.Fatal("Pull copies did not join the same batch")
		}
		requestID = *ready.CommitRequestID
	}
	if len(pulls) != 2 || hex.EncodeToString(pulls[0]) == hex.EncodeToString(pulls[1]) {
		t.Fatalf("Pull authorizations = %d, want two different signatures", len(pulls))
	}
	cancel, done = runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	awaitCopiesCommitted(t, runtime, copies)
	sends, extras := provider.sent()
	if len(sends) != 1 || len(sends[0]) != 2 {
		t.Fatalf("submissions = %v, want one two-piece batch", sends)
	}
	payer := provider.target.ContextIdentity().Payer
	for _, extra := range pulls {
		nonce, err := storagecommit.ExtraDataNonce(extra)
		if err != nil {
			t.Fatal(err)
		}
		state, err := nonces.FindAddedPiecesByNonce(t.Context(), payer, nonce, 1)
		if !errors.Is(err, warmstorage.ErrNotFound) {
			t.Fatalf("Pull nonce = %#v, %v, want unconsumed", state, err)
		}
	}
	nonce, err := storagecommit.ExtraDataNonce(extras[0])
	if err != nil {
		t.Fatal(err)
	}
	state, err := nonces.FindAddedPiecesByNonce(t.Context(), payer, nonce, len(sends[0]))
	if err != nil || state == nil || !state.DataSetID.Equal(provider.dataSet) {
		t.Fatalf("Commit nonce = %#v, %v, want consumed", state, err)
	}
}

func TestPullInvalidEvidenceNeverReachesProvider(t *testing.T) {
	for _, scenario := range []string{"missing ledger", "foreign content", "foreign data set", "invalid authorization", "invalid CID", "resolved attempt", "reservation rollback", "reservation rollback exhausted"} {
		t.Run(scenario, func(t *testing.T) {
			var calls atomic.Int64
			var retryLimit *int
			if scenario == "reservation rollback exhausted" {
				retryLimit = new(0)
			}
			rollback := scenario == "reservation rollback" || scenario == "reservation rollback exhausted"
			runtime, pipeline, row := newPullErrorTask(t, nil, retryLimit, &calls)
			var input storagepipeline.CopyGenerationInput
			if err := json.Unmarshal(row.Input, &input); err != nil {
				t.Fatal(err)
			}
			if rollback {
				testutil.FailWrites(t, runtime.db, "storage_pull_attempts", "INSERT", "", "injected reservation failure")
			} else {
				sources, err := runtime.repos.Contents.ListReadableCommittedCopies(t.Context(), pipeline.upload.ID)
				if err != nil || len(sources) != 1 {
					t.Fatalf("sources = %v, %v", sources, err)
				}
				source := sources[0]
				if err := runtime.repos.Contents.ReservePullRequest(t.Context(), repository.ReservePullRequestInput{
					CopyID: input.CopyID, Generation: input.Generation, TaskID: row.ID, AttemptID: "existing-pull",
					SourceProviderID: &source.ProviderID, SourceDataSetID: &source.DataSetID, SourcePieceID: &source.PieceID,
					SourcePieceCID: source.PieceCID, SourceRetrievalURL: source.RetrievalURL, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(7)),
				}); err != nil {
					t.Fatal(err)
				}
				query := runtime.db.NewUpdate().Model((*storagepull.Attempt)(nil)).Where("attempt_id = ?", "existing-pull")
				switch scenario {
				case "missing ledger":
					_, err = runtime.db.NewDelete().Model((*storagepull.Attempt)(nil)).Where("attempt_id = ?", "existing-pull").Exec(t.Context())
				case "foreign content":
					_, err = query.Set("content_id = ?", pipeline.upload.ID+1).Exec(t.Context())
				case "foreign data set":
					_, err = query.Set("storage_data_set_id = ?", pipeline.source.StorageDataSetID).Exec(t.Context())
				case "invalid authorization":
					_, err = query.Set("extra_data_hex = ?", "invalid").Exec(t.Context())
				case "invalid CID":
					_, err = query.Set("source_piece_cid = ?", "invalid").Exec(t.Context())
				case "resolved attempt":
					_, err = query.Set("resolved_at = ?", time.Now()).Exec(t.Context())
				}
				if err != nil {
					t.Fatal(err)
				}
				checkpoint, err := json.Marshal(struct {
					storagepipeline.ExecutionIdentity
					AttemptID string `json:"attempt_id"`
				}{testStorageExecutionIdentity(), "existing-pull"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("checkpoint_json = ?", json.RawMessage(checkpoint)).Where("id = ?", row.ID).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
			}

			limitedRepos := *runtime.repos
			limitedRepos.Tasks = &limitedClaimRepository{TaskRepository: runtime.repos.Tasks, maximum: 1}
			engine := newTestEngine(t, runtime, testEngineOptions{repos: &limitedRepos})
			cancel, done := runEngine(t, engine)
			defer stopHandlerEngine(t, cancel, done)
			result := awaitTransition(t, runtime, row.ID, func(row *model.Task) bool {
				return row.Status == model.TaskStatusFailed || (row.Status == model.TaskStatusPending && row.RetryCount > 0)
			})
			if calls.Load() != 0 {
				t.Fatalf("provider calls = %d", calls.Load())
			}
			if rollback {
				count, err := runtime.db.NewSelect().Model((*storagepull.Attempt)(nil)).Count(t.Context())
				if err != nil || count != 0 || len(result.Checkpoint) != 0 {
					t.Fatalf("rollback evidence = %d, %s, %v", count, result.Checkpoint, err)
				}
				if retryLimit != nil {
					copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
					if err != nil || copyRow.Status != model.StorageCopyStatusPending || copyRow.ActiveTaskID == nil || *copyRow.ActiveTaskID != row.ID ||
						result.FailureReason == nil || *result.FailureReason != "attempts_exhausted" || !handlerTaskRetryable(t, runtime, result) {
						t.Fatalf("exhausted unsubmitted recovery lost its owner or retry eligibility: %#v, %#v, %v", result, copyRow, err)
					}
				}
			} else if result.FailureReason == nil || *result.FailureReason != storagepull.FailureOutcomeUnknown {
				t.Fatalf("invalid evidence result = %#v", result)
			}
		})
	}
}

func seedSealedReplacementBatch(t *testing.T, runtime handlerTestRuntime, members int, phase storagecommit.RequestStatus) (*model.StorageCopy, *testutil.MockStorageTarget, *storagecommit.Request) {
	t.Helper()
	copyRow, target, _ := seedReplacementPullTarget(t, runtime, true)
	contentBytes := bytes.Repeat([]byte{1}, 128)
	identity, err := piece.Calculate(bytes.NewReader(contentBytes))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.db.NewUpdate().Model((*model.StorageContent)(nil)).Set("piece_cid = ?", identity.CIDv2.String()).Set("checksum = ?", testutil.StorageChecksum(string(contentBytes))).Where("id = ?", copyRow.ContentID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	copies := []*model.StorageCopy{copyRow}
	if members == 2 {
		content, err := runtime.repos.Contents.EnsureContent(t.Context(), repository.EnsureContentInput{BucketID: copyRow.BucketID, ContentSize: 128, RequestedCopies: 2, Checksum: testutil.StorageChecksum("other-sealed-member")})
		if err != nil {
			t.Fatal(err)
		}
		version := &model.ObjectVersion{VersionID: model.NewVersionID(), BucketID: copyRow.BucketID, Key: "other-sealed-member", ContentID: &content.ID, Size: 128, ETag: "other-sealed-member", ContentType: "application/octet-stream"}
		if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(t.Context(), version); err != nil {
			t.Fatal(err)
		}
		if err := runtime.repos.Contents.CreateUploadCopiesForBindings(t.Context(), content.ID, []repository.UploadCopyBindingInput{{StorageDataSetID: copyRow.StorageDataSetID, CopyIndex: copyRow.CopyIndex, ProviderID: copyRow.ProviderID, TransferMethod: model.StorageCopyTransferMethodPeerPull}}); err != nil {
			t.Fatal(err)
		}
		other, err := runtime.repos.Contents.GetUploadCopyForDataSet(t.Context(), content.ID, copyRow.StorageDataSetID)
		if err != nil {
			t.Fatal(err)
		}
		copies = append(copies, other)
	}
	sealMembers := make([]repository.SealMember, len(copies))
	for i, row := range copies {
		pieceCID := identity.CIDv2
		if i != 0 {
			pieceCID = testPieceCID(t, "other-sealed-member")
		}
		if err := runtime.repos.Contents.MarkUploadCopyPieceReady(t.Context(), repository.MarkUploadCopyPieceReadyInput{StorageCopyID: row.ID, ContentID: row.ContentID, CopyIndex: row.CopyIndex, PieceCID: pieceCID.String(), RetrievalURL: target.PieceURL(pieceCID)}); err != nil {
			t.Fatal(err)
		}
		sealMembers[i] = repository.SealMember{CopyID: row.ID, ContentID: row.ContentID, PieceCID: pieceCID.String()}
	}
	fixture := registrationFixture{runtime: runtime, dataSet: &model.StorageDataSet{ID: copyRow.StorageDataSetID}, copies: copies}
	requestID, taskID := fixture.collect(t)
	if _, err := runtime.repos.Contents.SealCommitRequest(t.Context(), repository.SealCommitRequestInput{RequestID: requestID, TaskID: taskID, Members: sealMembers, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(90))}); err != nil {
		t.Fatal(err)
	}
	if phase == storagecommit.RequestStatusSubmitted {
		if err := runtime.repos.Contents.BeginCommitSubmission(t.Context(), repository.BeginCommitSubmissionInput{RequestID: requestID, TaskID: taskID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := runtime.repos.Contents.ReturnCommitMembersToTransfer(t.Context(), requestID, taskID, []int64{copyRow.ID}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(time.Hour)).Set("wait_reason = ?", "commit_members").Where("id = ?", taskID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	request, err := runtime.repos.Contents.GetCommitRequest(t.Context(), requestID)
	if err != nil {
		t.Fatal(err)
	}
	copyRow, err = runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
	if err != nil {
		t.Fatal(err)
	}
	return copyRow, target, request
}

func runOneStorageTask(t *testing.T, runtime handlerTestRuntime, row *model.Task, status model.TaskStatus) *model.Task {
	t.Helper()
	return runStorageTaskClaims(t, runtime, row, status, 1)
}

func runStorageTaskClaims(t *testing.T, runtime handlerTestRuntime, row *model.Task, status model.TaskStatus, claims int) *model.Task {
	t.Helper()
	return runStorageTaskClaimsAfterStart(t, runtime, row, status, claims, nil)
}

func runStorageTaskClaimsAfterStart(t *testing.T, runtime handlerTestRuntime, row *model.Task, status model.TaskStatus, claims int, afterStart func()) *model.Task {
	t.Helper()
	current := stepTaskWith(t, runtime, row, claims, testEngineOptions{}, afterStart)
	if current.Status != status {
		t.Fatalf("task %d after %d claims: %s, want %s", row.ID, claims, describeTask(current), status)
	}
	return current
}

func TestTransferPlanOnDrainingDataSet(t *testing.T) {
	for _, phase := range []storagecommit.RequestStatus{"", storagecommit.RequestStatusReady, storagecommit.RequestStatusSubmitted} {
		name := string(phase)
		if name == "" {
			name = "unsigned"
		}
		t.Run(name, func(t *testing.T) {
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{policy: cache.EvictionPolicyNone})
			initialStatus := model.StorageCopyStatusPending
			if phase != "" {
				initialStatus = model.StorageCopyStatusPieceReady
			}
			pipeline := seedCopyPipeline(t, runtime, initialStatus)
			var original *storagecommit.Request
			if phase != "" {
				fixture := registrationFixture{runtime: runtime, dataSet: pipeline.targetSet, copies: []*model.StorageCopy{pipeline.target}}
				requestID, taskID := fixture.collect(t)
				if _, err := runtime.repos.Contents.SealCommitRequest(t.Context(), repository.SealCommitRequestInput{
					RequestID: requestID, TaskID: taskID, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(90)),
					Members: []repository.SealMember{{CopyID: pipeline.target.ID, ContentID: pipeline.target.ContentID, PieceCID: pipeline.pieceCID.String()}},
				}); err != nil {
					t.Fatal(err)
				}
				if phase == storagecommit.RequestStatusSubmitted {
					if err := runtime.repos.Contents.BeginCommitSubmission(t.Context(), repository.BeginCommitSubmissionInput{RequestID: requestID, TaskID: taskID}); err != nil {
						t.Fatal(err)
					}
				}
				if err := runtime.repos.Contents.ReturnCommitMembersToTransfer(t.Context(), requestID, taskID, []int64{pipeline.target.ID}, time.Now()); err != nil {
					t.Fatal(err)
				}
				var err error
				original, err = runtime.repos.Contents.GetCommitRequest(t.Context(), requestID)
				if err != nil {
					t.Fatal(err)
				}
			}
			replacement, _, err := runtime.repos.Replacements.Authorize(t.Context(), repository.AuthorizeReplacementInput{
				BucketID: pipeline.upload.BucketID, SourceDataSetID: pipeline.target.StorageDataSetID,
				SelectionMode: storagereplacement.SelectionModeManual, TargetProviderID: testOnChainID(t, 990001), ClientRequestID: "draining-transfer",
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := markTestDataSetReady(t, runtime, t.Context(), repository.MarkDataSetReadyInput{ID: replacement.TargetDataSetID, DataSetID: testOnChainID(t, 990002)}); err != nil {
				t.Fatal(err)
			}
			if err := activateReplacement(t, runtime, replacement.ID); err != nil {
				t.Fatal(err)
			}
			binding, err := runtime.repos.Contents.GetDataSetBindingByID(t.Context(), pipeline.target.StorageDataSetID)
			if err != nil || binding.Status != model.StorageDataSetStatusDraining {
				t.Fatalf("source binding = %#v, %v, want draining", binding, err)
			}
			plan := bindCopyTask(t, runtime, pipeline.target, model.TaskTypeStorageTransferPlan)
			if original == nil {
				waiting := runOneStorageTask(t, runtime, plan, model.TaskStatusPending)
				if waiting.WaitReason == nil || *waiting.WaitReason != "dataset" {
					t.Fatalf("unsigned transfer = %#v, want data set wait", waiting)
				}
				return
			}
			runOneStorageTask(t, runtime, plan, model.TaskStatusCompleted)
			restored, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
			if err != nil || restored.ActiveTaskID == nil || restored.CommitRequestID == nil || *restored.CommitRequestID != original.RequestID || restored.CommitPosition == nil || *restored.CommitPosition != 0 {
				t.Fatalf("planned signed member = %#v, %v", restored, err)
			}
			pullTask, err := runtime.repos.Tasks.GetByID(t.Context(), *restored.ActiveTaskID)
			if err != nil || pullTask.Type != model.TaskTypeStoragePull {
				t.Fatalf("transfer task = %#v, %v, want Pull", pullTask, err)
			}
			current, err := runtime.repos.Contents.GetCommitRequest(t.Context(), original.RequestID)
			if err != nil || current.Status != phase || current.ExtraDataHex == nil || *current.ExtraDataHex != *original.ExtraDataHex {
				t.Fatalf("Commit after transfer plan = %#v, %v", current, err)
			}
		})
	}
}

func TestSealedReplacementTransferKeepsOriginalBatch(t *testing.T) {
	for _, members := range []int{1, 2} {
		for _, phase := range []storagecommit.RequestStatus{storagecommit.RequestStatusReady, storagecommit.RequestStatusSubmitted} {
			for _, cacheRestore := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d members/%s/cache=%v", members, phase, cacheRestore), func(t *testing.T) {
					client := &testutil.MockStorageClient{}
					local := bytes.Repeat([]byte{1}, 128)
					cacheStore := &testutil.MockCache{
						ExistsFunc: func(context.Context, string, string) bool { return true },
						GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
							return io.NopCloser(bytes.NewReader(local)), &cache.ObjectInfo{Size: int64(len(local))}, nil
						},
					}
					runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
						cache: cacheStore, storage: client, policy: cache.EvictionPolicyNone,
						parkedPieces: parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
							return synapse.ParkedPieceReady, nil
						}),
					})
					copyRow, target, original := seedSealedReplacementBatch(t, runtime, members, phase)
					target.SubmitPullFunc = func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
						if cacheRestore {
							return pullStatusResult(request, storage.PullStatusFailed), nil
						}
						return pullStatusResult(request, storage.PullStatusComplete), nil
					}
					target.UploadStoreSessionFunc = func(_ context.Context, _ string, _ string, reader io.Reader, options *storage.StoreOptions) (*storage.StoreResult, error) {
						data, err := io.ReadAll(reader)
						if err != nil {
							return nil, err
						}
						return &storage.StoreResult{PieceCID: options.PieceCID, Size: int64(len(data))}, nil
					}
					client.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
						return target, nil
					}
					planTask := bindCopyTask(t, runtime, copyRow, model.TaskTypeStorageTransferPlan)
					runOneStorageTask(t, runtime, planTask, model.TaskStatusCompleted)
					planned, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
					if err != nil || planned.ActiveTaskID == nil {
						t.Fatalf("planned transfer = %#v, %v", planned, err)
					}
					pullTask, err := runtime.repos.Tasks.GetByID(t.Context(), *planned.ActiveTaskID)
					if err != nil || pullTask.Type != model.TaskTypeStoragePull {
						t.Fatalf("transfer task = %#v, %v, want Pull", pullTask, err)
					}
					runOneStorageTask(t, runtime, pullTask, model.TaskStatusCompleted)
					restored, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
					if err != nil || restored.CommitRequestID == nil || *restored.CommitRequestID != original.RequestID || restored.CommitPosition == nil || *restored.CommitPosition != 0 {
						t.Fatalf("recovery copy = %#v, %v", restored, err)
					}
					var history []storagepull.Attempt
					if err := runtime.db.NewSelect().Model(&history).Where("content_id = ? AND storage_data_set_id = ?", copyRow.ContentID, copyRow.StorageDataSetID).Scan(t.Context()); err != nil {
						t.Fatal(err)
					}
					if len(history) != 1 || history[0].ResolvedAt == nil || history[0].ExtraDataHex == *original.ExtraDataHex {
						t.Fatalf("independent Pull authorization = %#v", history)
					}
					attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(t.Context(), copyRow.ContentID, copyRow.StorageDataSetID)
					if !errors.Is(err, repository.ErrNotFound) {
						t.Fatalf("unresolved attempt = %#v, %v", attempt, err)
					}
					if cacheRestore {
						if restored.TransferMethod != model.StorageCopyTransferMethodCacheRestore || restored.ActiveTaskID == nil || history[0].Status != storagepull.AttemptStatusAbandoned {
							t.Fatalf("cache recovery = %#v", restored)
						}
						storeTask, err := runtime.repos.Tasks.GetByID(t.Context(), *restored.ActiveTaskID)
						if err != nil {
							t.Fatal(err)
						}
						runOneStorageTask(t, runtime, storeTask, model.TaskStatusCompleted)
					} else if restored.TransferMethod != model.StorageCopyTransferMethodPeerPull || history[0].Status != storagepull.AttemptStatusAttempted {
						t.Fatalf("Pull recovery = %#v", restored)
					}
					restored, err = runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
					if err != nil || restored.Status != model.StorageCopyStatusCommitting || restored.ActiveTaskID != nil || restored.WorkTaskID() == nil || *restored.WorkTaskID() != *original.TaskID {
						t.Fatalf("restored member = %#v, %v", restored, err)
					}
					current, err := runtime.repos.Contents.GetCommitRequest(t.Context(), original.RequestID)
					if err != nil || current.Status != original.Status || current.PieceCount != members || current.ExtraDataHex == nil || *current.ExtraDataHex != *original.ExtraDataHex {
						t.Fatalf("Commit after cache restore = %#v, %v", current, err)
					}
					commitTask, err := runtime.repos.Tasks.GetByID(t.Context(), *original.TaskID)
					if err != nil || commitTask.AvailableAt.After(time.Now()) {
						t.Fatalf("Commit wake = %#v, %v", commitTask, err)
					}
				})
			}
		}
	}
}

// gatedCommitNonces holds Commit's decision while other schedulers inspect its
// released member, so the test exercises the ownership race deterministically.
type gatedCommitNonces struct {
	*testutil.MockCommitNonces
	gate <-chan struct{}
}

func (n gatedCommitNonces) FindAddedPiecesByNonce(ctx context.Context, payer common.Address, nonce sdktypes.BigInt, pieceCount int) (*warmstorage.AddedPieces, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.gate:
		return n.MockCommitNonces.FindAddedPiecesByNonce(ctx, payer, nonce, pieceCount)
	}
}

func TestSealedMemberWaitsForCommitAcrossConcurrentSchedulers(t *testing.T) {
	for _, phase := range []storagecommit.RequestStatus{storagecommit.RequestStatusReady, storagecommit.RequestStatusSubmitted} {
		t.Run(string(phase), func(t *testing.T) {
			gate := make(chan struct{})
			client := &testutil.MockStorageClient{}
			nonces := gatedCommitNonces{MockCommitNonces: &testutil.MockCommitNonces{}, gate: gate}
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
				storage: client, commitNonces: nonces, policy: cache.EvictionPolicyNone,
				cache: &testutil.MockCache{ExistsFunc: func(context.Context, string, string) bool { return false }},
			})
			copyRow, target, original := seedSealedReplacementBatch(t, runtime, 2, phase)
			target.SubmitPullFunc = func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
				return pullStatusResult(request, storage.PullStatusFailed), nil
			}
			client.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
				return target, nil
			}
			pullTask := bindCopyTask(t, runtime, copyRow, model.TaskTypeStoragePull)
			runOneStorageTask(t, runtime, pullTask, model.TaskStatusFailed)
			released, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
			if err != nil || released.ActiveTaskID != nil || released.WorkTaskID() == nil || *released.WorkTaskID() != *original.TaskID {
				t.Fatalf("released member owner = %#v, %v", released, err)
			}
			// Hold the registration owner while the other schedulers inspect its sealed members.
			commitClaim, err := runtime.repos.Tasks.ClaimNext(t.Context(), time.Hour, repository.TaskClaimFilter{})
			if err != nil || commitClaim == nil || commitClaim.ID != *original.TaskID {
				t.Fatalf("claim original Commit owner: %#v, %v", commitClaim, err)
			}
			binding, err := runtime.repos.Contents.GetDataSetBindingByID(t.Context(), copyRow.StorageDataSetID)
			if err != nil || binding.EnsureTaskID == nil {
				t.Fatalf("ready data set has no creation owner: %#v %v", binding, err)
			}
			ensure, err := runtime.repos.Tasks.GetByID(t.Context(), *binding.EnsureTaskID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusPending).Set("finished_at = NULL").Set("resume_mode = ?", model.TaskResumeModeRecover).Set("available_at = ?", time.Now()).Where("id = ?", ensure.ID).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			replacement := new(storagereplacement.Replacement)
			if err := runtime.db.NewSelect().Model(replacement).Where("target_data_set_id = ?", copyRow.StorageDataSetID).Scan(t.Context()); err != nil {
				t.Fatal(err)
			}
			coordinator, _, err := runtime.service.EnqueueTx(t.Context(), taskengine.EnqueueRequest{
				Type:  model.TaskTypeProviderReplacementCoordinate,
				Input: storagereplacement.CoordinateInput{ReplacementID: replacement.ID, Generation: replacement.TaskGeneration},
			}, func(ctx context.Context, repos *repository.Repositories, row *model.Task, _ bool) error {
				return repos.Replacements.BindTask(ctx, replacement.ID, replacement.TaskGeneration, row.ID)
			})
			if err != nil {
				t.Fatal(err)
			}
			retryAt := make(chan time.Time, 1)
			engine := newTestEngine(t, runtime, testEngineOptions{concurrency: 3, onSettled: func(row *model.Task, transition repository.TaskTransition) {
				if row.ID == *original.TaskID && transition.IncrementRetry {
					select {
					case retryAt <- transition.AvailableAt:
					default:
					}
				}
			}})
			cancel, done := runEngine(t, engine)
			closed := false
			defer func() {
				if !closed {
					close(gate)
				}
				stopHandlerEngine(t, cancel, done)
			}()
			awaitTask(t, runtime, ensure.ID, model.TaskStatusCompleted)
			awaitTransition(t, runtime, coordinator.ID, func(row *model.Task) bool {
				return row.Status == model.TaskStatusPending && row.WaitReason != nil && *row.WaitReason == "copy_work"
			})
			released, err = runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
			if err != nil || released.ActiveTaskID != nil || released.Status != model.StorageCopyStatusPending || released.CommitRequestID == nil || *released.CommitRequestID != original.RequestID || released.CommitPosition == nil {
				t.Fatalf("scheduler stole sealed member = %#v, %v", released, err)
			}
			close(gate)
			closed = true
			if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("lease_until = ?", time.Now().Add(-time.Second)).Where("id = ? AND claim_generation = ?", commitClaim.ID, commitClaim.ClaimGeneration).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			var scheduledAt time.Time
			select {
			case scheduledAt = <-retryAt:
			case <-time.After(testwait.Timeout):
				t.Fatal("Commit did not schedule member recovery")
			}
			stopHandlerEngine(t, cancel, done)
			retried, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), copyRow.ID)
			if err != nil || retried.ActiveTaskID == nil {
				t.Fatalf("Commit did not retain the recovery owner: %#v, %v", retried, err)
			}
			next, err := runtime.repos.Tasks.GetByID(t.Context(), *retried.ActiveTaskID)
			if err != nil || next == nil || next.Type != model.TaskTypeStorageTransferPlan || !next.AvailableAt.Equal(scheduledAt.Truncate(time.Microsecond)) || retried.CommitRequestID == nil || *retried.CommitRequestID != original.RequestID || retried.CommitPosition == nil || *retried.CommitPosition != *released.CommitPosition || retried.WorkGeneration != released.WorkGeneration+1 {
				t.Fatalf("Commit retry = %#v, %#v, %v", retried, next, err)
			}
			parent := awaitTransition(t, runtime, *original.TaskID, func(row *model.Task) bool {
				return row.Status == model.TaskStatusPending && row.RetryCount == 1
			})
			if parent.ClaimGeneration <= commitClaim.ClaimGeneration {
				t.Fatalf("original Commit lease was not taken over: %d <= %d", parent.ClaimGeneration, commitClaim.ClaimGeneration)
			}
			request, err := runtime.repos.Contents.GetCommitRequest(t.Context(), original.RequestID)
			if err != nil || request.Status != phase || request.TaskID == nil || *request.TaskID != parent.ID || request.ExtraDataHex == nil || *request.ExtraDataHex != *original.ExtraDataHex {
				t.Fatalf("Commit retry changed its registration evidence: %#v, %v", request, err)
			}
		})
	}
}

func TestPullLateCompletionResolvesAttemptAfterCommitConfirmed(t *testing.T) {
	var calls atomic.Int64
	runtime, pipeline, row := newPullErrorTask(t, nil, nil, &calls)
	var input storagepipeline.CopyGenerationInput
	if err := json.Unmarshal(row.Input, &input); err != nil {
		t.Fatal(err)
	}
	sources, err := runtime.repos.Contents.ListReadableCommittedCopies(t.Context(), pipeline.upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	source := sources[0]
	if err := runtime.repos.Contents.ReservePullRequest(t.Context(), repository.ReservePullRequestInput{
		CopyID: input.CopyID, Generation: input.Generation, TaskID: row.ID, AttemptID: "late-pull",
		SourceProviderID: &source.ProviderID, SourceDataSetID: &source.DataSetID, SourcePieceID: &source.PieceID,
		SourcePieceCID: source.PieceCID, SourceRetrievalURL: source.RetrievalURL, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(7)),
	}); err != nil {
		t.Fatal(err)
	}
	pieceID := testOnChainID(t, 9002)
	if err := runtime.repos.Contents.MarkUploadCopyPieceReady(t.Context(), repository.MarkUploadCopyPieceReadyInput{StorageCopyID: pipeline.target.ID, ContentID: pipeline.upload.ID, CopyIndex: pipeline.target.CopyIndex, PieceCID: pipeline.pieceCID.String()}); err != nil {
		t.Fatal(err)
	}
	fixture := registrationFixture{runtime: runtime, dataSet: pipeline.targetSet, copies: []*model.StorageCopy{pipeline.target}}
	requestID, taskID := fixture.collect(t)
	if _, err := runtime.repos.Contents.SealCommitRequest(t.Context(), repository.SealCommitRequestInput{RequestID: requestID, TaskID: taskID, Members: []repository.SealMember{{CopyID: pipeline.target.ID, ContentID: pipeline.upload.ID, PieceCID: pipeline.pieceCID.String()}}, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(90))}); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.repos.Contents.ConfirmCommitRequest(t.Context(), repository.ConfirmCommitRequestInput{RequestID: requestID, TaskID: taskID, FirstPieceID: pieceID, RetrievalURLs: []string{"https://target.example/piece/" + pipeline.pieceCID.String()}}); err != nil {
		t.Fatal(err)
	}
	// No checkpoint remains, but the ledger still owns the unfinished request.
	runOneStorageTask(t, runtime, row, model.TaskStatusCompleted)
	settled, err := runtime.repos.Contents.GetPullAttempt(t.Context(), "late-pull", pipeline.upload.ID, pipeline.target.StorageDataSetID)
	if err != nil || settled.ResolvedAt == nil {
		t.Fatalf("late attempt = %#v, %v", settled, err)
	}
	copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), pipeline.target.ID)
	if err != nil || copyRow.Status != model.StorageCopyStatusCommitted || copyRow.PieceID == nil || !copyRow.PieceID.Equal(pieceID) || copyRow.ActiveTaskID != nil || calls.Load() != 0 {
		t.Fatalf("late copy = %#v, calls=%d, %v", copyRow, calls.Load(), err)
	}
}

func TestCompletedPullStopsWhenDataSetServiceEnds(t *testing.T) {
	var calls, queries atomic.Int32
	runtime, pipeline, row := newPullTask(t, func(_ context.Context, r storage.PullRequest) (*storage.PullResult, error) {
		calls.Add(1)
		return pullStatusResult(r, storage.PullStatusComplete), nil
	}, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
		queries.Add(1)
		return synapse.ParkedPieceProcessing, nil
	}), nil)
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	target, err := runtime.storage.OpenDataSetTarget(t.Context(), pipeline.targetSet.DataSetID.SDK(), storage.NewDataSetContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	target.(*testutil.MockStorageTarget).CheckWritableFunc = func(context.Context) error {
		return &synapse.DataSetServiceEndedError{Cause: storage.ErrDataSetUnavailable}
	}
	wakeTask(t, runtime, row.ID)
	failed := assertProtectedPullFailure(t, runtime, pipeline, row, storagepull.FailureOutcomeUnknown)
	if failed.RetryCount != row.RetryCount || calls.Load() != 1 || queries.Load() != 1 {
		t.Fatalf("service ended: retries=%d calls=%d queries=%d", failed.RetryCount, calls.Load(), queries.Load())
	}
}

func TestCompletedPullMissingWithoutCheckpoint(t *testing.T) {
	for _, terminated := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminated=%t", terminated), func(t *testing.T) {
			ctx := t.Context()
			var calls, queries atomic.Int32
			runtime, pipeline, row := newPullTask(t, func(_ context.Context, r storage.PullRequest) (*storage.PullResult, error) {
				calls.Add(1)
				return pullStatusResult(r, storage.PullStatusComplete), nil
			}, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
				if queries.Add(1) == 1 {
					return synapse.ParkedPieceProcessing, nil
				}
				return synapse.ParkedPieceMissing, nil
			}), nil)
			runtime.cache.(*testutil.MockCache).ExistsFunc = func(context.Context, string, string) bool { return true }
			version := addPullVersion(t, runtime, pipeline)
			if err := runtime.repos.Objects.SetVersionCachePresence(ctx, version.VersionID, true); err != nil {
				t.Fatal(err)
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("checkpoint_json = NULL").Where("id = ?", row.ID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			target, err := runtime.storage.OpenDataSetTarget(ctx, pipeline.targetSet.DataSetID.SDK(), storage.NewDataSetContextOptions{})
			if err != nil {
				t.Fatal(err)
			}
			var checks atomic.Int32
			target.(*testutil.MockStorageTarget).CheckWritableFunc = func(context.Context) error {
				if checks.Add(1) == 1 {
					return io.ErrUnexpectedEOF
				}
				if terminated {
					return &storage.DataSetPDPPaymentTerminatedError{DataSetID: pipeline.targetSet.DataSetID.SDK(), PDPEndEpoch: 123}
				}
				return nil
			}
			wakeTask(t, runtime, row.ID)
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(ctx, pipeline.target.ContentID, pipeline.target.StorageDataSetID)
			if err != nil || attempt.ProviderCompletedAt == nil || checks.Load() != 1 || queries.Load() != 1 {
				t.Fatalf("chain read failure: attempt=%v err=%v checks=%d queries=%d", attempt, err, checks.Load(), queries.Load())
			}
			wakeTask(t, runtime, row.ID)
			want := model.TaskStatusCompleted
			if terminated {
				want = model.TaskStatusFailed
			}
			row = runOneStorageTask(t, runtime, row, want)
			copyRow := loadCopy(t, runtime, pipeline.target.ID)
			if terminated {
				if row.FailureReason == nil || *row.FailureReason != storagepull.FailurePaymentTerminated || copyRow.ActiveTaskID != nil || queries.Load() != 1 {
					t.Fatalf("termination: %s, copy=%+v", describeTask(row), copyRow)
				}
			} else if copyRow.TransferMethod != model.StorageCopyTransferMethodCacheRestore || copyRow.ActiveTaskID == nil || queries.Load() != 2 {
				t.Fatalf("missing piece did not fall back to cache: %+v", copyRow)
			}
			if calls.Load() != 1 || checks.Load() != 2 {
				t.Fatalf("calls=%d checks=%d", calls.Load(), checks.Load())
			}
		})
	}
}

func TestPullCompletionCheckpointRollback(t *testing.T) {
	ctx := t.Context()
	var calls, queries atomic.Int32
	runtime, pipeline, row := newPullTask(t, func(_ context.Context, r storage.PullRequest) (*storage.PullResult, error) {
		calls.Add(1)
		return pullStatusResult(r, storage.PullStatusComplete), nil
	}, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
		queries.Add(1)
		return synapse.ParkedPieceMissing, nil
	}), nil)
	if _, err := runtime.db.ExecContext(ctx, `ALTER TABLE tasks ADD CONSTRAINT reject_acceptance CHECK (checkpoint_json->>'accepted' IS DISTINCT FROM 'true')`); err != nil {
		t.Fatal(err)
	}
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(ctx, pipeline.target.ContentID, pipeline.target.StorageDataSetID)
	if err != nil || attempt.ProviderCompletedAt != nil || queries.Load() != 0 || calls.Load() != 1 || row.ResumeMode != model.TaskResumeModeRecover {
		t.Fatalf("rollback: attempt=%v err=%v queries=%d calls=%d task=%s", attempt, err, queries.Load(), calls.Load(), describeTask(row))
	}
	if _, err := runtime.db.ExecContext(ctx, "ALTER TABLE tasks DROP CONSTRAINT reject_acceptance"); err != nil {
		t.Fatal(err)
	}
	wakeTask(t, runtime, row.ID)
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	if row.ResumeMode != model.TaskResumeModeExecute || queries.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("expected unknown outcome recovery: %s", describeTask(row))
	}
}
