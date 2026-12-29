package task_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/types"
	"github.com/strahe/synapse-go/storage"
)

func TestReplacementStopsOnPullPaymentTermination(t *testing.T) {
	for _, tt := range []struct {
		name     string
		released bool
		late     bool
	}{
		{name: "retained owner"},
		{name: "released copy", released: true},
		{name: "pull failed after replacement retry", released: true, late: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			runtime, replacement, coordinator := replacementBatchFixture(t, 1, true, 128)
			coordinator = runOneStorageTask(t, runtime, coordinator, model.TaskStatusPending)
			item, err := runtime.repos.Replacements.NextPendingReplacementItem(ctx, replacement.ID)
			if err != nil || item == nil {
				t.Fatalf("migration item = %#v, %v", item, err)
			}
			target, err := runtime.repos.Contents.GetUploadCopyForDataSet(ctx, item.ContentID, replacement.TargetDataSetID)
			if err != nil || target == nil {
				t.Fatalf("migration target = %#v, %v", target, err)
			}
			pull := bindCopyTask(t, runtime, target, model.TaskTypeStoragePull)
			if tt.late {
				settleHandlerTaskFixture(t, runtime, coordinator.ID, model.TaskStatusFailed, new("attempts_exhausted"))
				if err := runtime.repos.Replacements.MarkFailed(ctx, replacement.ID, nil, "migration stopped"); err != nil {
					t.Fatal(err)
				}
				coordinator, err = runtime.service.Retry(ctx, coordinator.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			settleHandlerTaskFixture(t, runtime, pull.ID, model.TaskStatusFailed, new(storagepull.FailurePaymentTerminated))
			if tt.released {
				if err := runtime.repos.Contents.MarkUploadCopyFailed(ctx, repository.MarkUploadCopyFailedInput{
					StorageCopyID: target.ID, ContentID: target.ContentID, CopyIndex: target.CopyIndex, LastError: "payment ended",
				}); err != nil {
					t.Fatal(err)
				}
				if err := runtime.repos.Contents.CompleteCopyTask(ctx, target.ID, *pull.Generation, pull.ID); err != nil {
					t.Fatal(err)
				}
			}
			stopped := runStorageTaskClaims(t, runtime, coordinator, model.TaskStatusFailed, 2)
			if stopped.FailureReason == nil || *stopped.FailureReason != "replacement_item_attention" || stopped.RetryCount != 0 {
				t.Fatalf("replacement did not stop for operator recovery: %s", describeTask(stopped))
			}
			if derefTaskField(stopped.LastError) != replacementCopyFailureMessage {
				t.Fatalf("migration recovery instructions: %s", describeTask(stopped))
			}
			failedPull := awaitTask(t, runtime, pull.ID, model.TaskStatusFailed)
			if retryable := handlerTaskRetryable(t, runtime, failedPull); retryable != !tt.released {
				t.Fatalf("Replicate data retryable = %v for released = %v", retryable, tt.released)
			}
			if next, err := runtime.repos.Tasks.GetDirectSuccessor(ctx, pull.ID); err != nil || next != nil {
				t.Fatalf("automatic pull retry = %#v, %v", next, err)
			}
			if !tt.released {
				next, err := runtime.service.Retry(ctx, pull.ID)
				if err != nil || next.Type != model.TaskTypeStoragePull || next.ResumeMode != model.TaskResumeModeRecover {
					t.Fatalf("manual pull recovery = %#v, %v", next, err)
				}
				return
			}
			manual, err := runtime.service.Retry(ctx, stopped.ID)
			if err != nil {
				t.Fatal(err)
			}
			manual = runOneStorageTask(t, runtime, manual, model.TaskStatusPending)
			next, err := runtime.repos.Tasks.GetDirectSuccessor(ctx, pull.ID)
			if err != nil || next == nil || next.Type != model.TaskTypeStorageTransferPlan {
				t.Fatalf("manual migration recovery = %#v, %v", next, err)
			}
			var progress struct {
				DependencyRetries map[string]int `json:"dependency_retries"`
			}
			if err := json.Unmarshal(manual.Checkpoint, &progress); err != nil || len(progress.DependencyRetries) != 0 {
				t.Fatalf("manual retry spent dependency budget: %s, %v", manual.Checkpoint, err)
			}
		})
	}
}

func TestReplacementKeepsSourcePullAfterPaymentTermination(t *testing.T) {
	ctx := t.Context()
	runtime, pipeline, pull := newPullTask(t, func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
		return pullStatusResult(request, storage.PullStatusPending), nil
	}, nil, nil)
	pending := runOneStorageTask(t, runtime, pull, model.TaskStatusPending)
	settleHandlerTaskFixture(t, runtime, pull.ID, model.TaskStatusFailed, new(storagepull.FailurePaymentTerminated))
	bucket, err := runtime.repos.Buckets.GetByID(ctx, pipeline.upload.BucketID)
	if err != nil {
		t.Fatal(err)
	}
	f := replacementSourceFixture{
		runtime: runtime, bucket: bucket, source: pipeline.targetSet,
		id: func(offset int64) types.OnChainID { return testOnChainID(t, 990000+offset) },
	}
	_, coordinator := f.replace(t)
	stopped := runStorageTaskClaims(t, runtime, coordinator, model.TaskStatusFailed, 3)
	if stopped.FailureReason == nil || *stopped.FailureReason != "replacement_source_write_failed" {
		t.Fatalf("source retirement did not stop: %s", describeTask(stopped))
	}
	if derefTaskField(stopped.LastError) != "Could not shut down the old provider. Payments ended before replication finished. In Tasks, retry the affected “Replicate data” tasks. Once they finish, retry the replacement." {
		t.Fatalf("source recovery instructions: %s", describeTask(stopped))
	}
	if next, err := runtime.repos.Tasks.GetDirectSuccessor(ctx, pull.ID); err != nil || next != nil {
		t.Fatalf("automatic source pull retry = %#v, %v", next, err)
	}
	manual, err := runtime.service.Retry(ctx, pull.ID)
	if err != nil || manual.ResumeMode != model.TaskResumeModeRecover || !testutil.JSONEqual(manual.Checkpoint, pending.Checkpoint) {
		t.Fatalf("manual source pull lost its request: %#v, %v", manual, err)
	}
	current, err := runtime.repos.Contents.GetUploadCopyByID(ctx, pipeline.target.ID)
	if err != nil || current.ActiveTaskID == nil || *current.ActiveTaskID != manual.ID || current.StorageDataSetID != pipeline.targetSet.ID {
		t.Fatalf("source write ownership = %#v, %v", current, err)
	}
}
