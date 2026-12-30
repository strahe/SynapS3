package task_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/types"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
)

func settleTerminatedReplacementPull(t *testing.T, runtime handlerTestRuntime, pipeline seededCopyPipeline, pull *model.Task) {
	t.Helper()
	ctx := t.Context()
	attempt, err := runtime.repos.Contents.GetUnresolvedPullAttempt(ctx, pipeline.target.ContentID, pipeline.targetSet.ID)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("contacted provider after payment termination")
	}))
	defer server.Close()
	bindPullPaymentTarget(t, runtime, pipeline, server, 123)
	failed := runOneStorageTask(t, runtime, pull, model.TaskStatusFailed)
	copyRow := loadCopy(t, runtime, pipeline.target.ID)
	if derefTaskField(failed.FailureReason) != storagepull.FailurePaymentTerminated ||
		copyRow.ActiveTaskID != nil || copyRow.Status != model.StorageCopyStatusFailed {
		t.Fatalf("payment termination: %s, status=%s owner=%v", describeTask(failed), copyRow.Status, copyRow.ActiveTaskID)
	}
	resolved, err := runtime.repos.Contents.GetPullAttempt(ctx, attempt.AttemptID, attempt.ContentID, attempt.StorageDataSetID)
	if err != nil || resolved.ResolvedAt == nil || resolved.Status != storagepull.AttemptStatusAbandoned {
		t.Fatalf("terminated pull = %#v, %v", resolved, err)
	}
}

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
			f := newReplacementSourceFixture(t, handlerRuntimeOptions{})
			runtime := f.runtime
			source := f.write(t, "migrate.bin", true)
			info, err := piece.CalculateFromBytes(make([]byte, 128))
			if err != nil {
				t.Fatal(err)
			}
			testutil.CommitStorageCopy(t, runtime.db, runtime.repos, testutil.CommitCopyInput{StorageCopyID: source.ID, PieceCID: info.CIDv2.String()})
			replacement, coordinator := f.replace(t)
			coordinator = runStorageTaskClaims(t, runtime, coordinator, model.TaskStatusPending, 2)
			target, err := runtime.repos.Contents.GetUploadCopyForDataSet(ctx, source.ContentID, replacement.TargetDataSetID)
			if err != nil || target == nil {
				t.Fatalf("migration target = %#v, %v", target, err)
			}
			binding, err := runtime.repos.Contents.GetDataSetBindingByID(ctx, replacement.TargetDataSetID)
			if err != nil {
				t.Fatal(err)
			}
			pipeline := seededCopyPipeline{target: target, targetSet: binding, targetClient: f.id(7).SDK()}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"status":"pending","pieces":[]}`))
			}))
			defer server.Close()
			bindPullPaymentTarget(t, runtime, pipeline, server, 0)
			pull := bindCopyTask(t, runtime, target, model.TaskTypeStoragePull)
			pull = runOneStorageTask(t, runtime, pull, model.TaskStatusPending)
			if derefTaskField(pull.WaitReason) != "provider_confirmation" {
				t.Fatalf("target pull not accepted: %s", describeTask(pull))
			}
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
			if tt.released {
				wakeTask(t, runtime, pull.ID)
				settleTerminatedReplacementPull(t, runtime, pipeline, pull)
			} else {
				settleHandlerTaskFixture(t, runtime, pull.ID, model.TaskStatusFailed, new(storagepull.FailurePaymentTerminated))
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
				settleTerminatedReplacementPull(t, runtime, pipeline, next)
				pull = next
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

func newPendingSourcePull(t *testing.T) (replacementSourceFixture, seededCopyPipeline, *model.Task) {
	t.Helper()
	runtime, pipeline, pull := newPullTask(t, func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
		return pullStatusResult(request, storage.PullStatusPending), nil
	}, nil, nil)
	pending := runOneStorageTask(t, runtime, pull, model.TaskStatusPending)
	if derefTaskField(pending.WaitReason) != "provider_confirmation" {
		t.Fatalf("source pull not accepted: %s", describeTask(pending))
	}
	bucket, err := runtime.repos.Buckets.GetByID(t.Context(), pipeline.upload.BucketID)
	if err != nil {
		t.Fatal(err)
	}
	f := replacementSourceFixture{
		runtime: runtime, bucket: bucket, source: pipeline.targetSet,
		id: func(offset int64) types.OnChainID { return testOnChainID(t, 990000+offset) },
	}
	return f, pipeline, pending
}

func TestReplacementReleasesSourcePullAfterPaymentTermination(t *testing.T) {
	f, pipeline, pull := newPendingSourcePull(t)
	replacement, coordinator := f.replace(t)
	waiting := runStorageTaskClaims(t, f.runtime, coordinator, model.TaskStatusPending, 3)
	if derefTaskField(waiting.WaitReason) != "source_writes" {
		t.Fatalf("expected replacement to wait for the source pull: %s", describeTask(waiting))
	}
	wakeTask(t, f.runtime, pull.ID)
	settleTerminatedReplacementPull(t, f.runtime, pipeline, pull)
	wakeTask(t, f.runtime, waiting.ID)
	assertSourceRetirement(t, f.runtime, replacement.ID, waiting)
}

func TestReplacementReleasesLegacySourcePullOnManualRetry(t *testing.T) {
	ctx := t.Context()
	f, pipeline, pull := newPendingSourcePull(t)
	runtime := f.runtime
	settleHandlerTaskFixture(t, runtime, pull.ID, model.TaskStatusFailed, new(storagepull.FailurePaymentTerminated))
	replacement, coordinator := f.replace(t)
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
	if err != nil || manual.ResumeMode != model.TaskResumeModeRecover || !testutil.JSONEqual(manual.Checkpoint, pull.Checkpoint) {
		t.Fatalf("manual source pull lost its request: %#v, %v", manual, err)
	}
	current, err := runtime.repos.Contents.GetUploadCopyByID(ctx, pipeline.target.ID)
	if err != nil || current.ActiveTaskID == nil || *current.ActiveTaskID != manual.ID || current.StorageDataSetID != pipeline.targetSet.ID {
		t.Fatalf("source write ownership = %#v, %v", current, err)
	}
	settleTerminatedReplacementPull(t, runtime, pipeline, manual)
	retry, err := runtime.service.Retry(ctx, stopped.ID)
	if err != nil {
		t.Fatal(err)
	}
	assertSourceRetirement(t, runtime, replacement.ID, retry)
}

func assertSourceRetirement(t *testing.T, runtime handlerTestRuntime, replacementID int64, coordinator *model.Task) {
	t.Helper()
	gate, err := runtime.repos.Replacements.EvaluateRetirementGate(t.Context(), replacementID, nil)
	if err != nil || gate.SourceWrites != 0 {
		t.Fatalf("source still has writes: %#v, %v", gate, err)
	}
	runOneStorageTask(t, runtime, coordinator, model.TaskStatusCompleted)
	stored, err := runtime.repos.Replacements.GetByID(t.Context(), replacementID)
	if err != nil || stored.Status != storagereplacement.StatusRetiring {
		t.Fatalf("expected source retirement: %#v, %v", stored, err)
	}
}
