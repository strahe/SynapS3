package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/bucketlifecycle"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerselect"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	idtypes "github.com/strahe/synaps3/internal/types"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
)

// refusedProvision is a one-replica bucket whose only seeded provider refuses
// to create data sets. Every other provider accepts as soon as it is selected.
type refusedProvision struct {
	runtime  handlerTestRuntime
	bucket   *model.Bucket
	task     *model.Task
	refusing idtypes.OnChainID
	creates  *atomic.Int64
}

func newRefusedProvision(t *testing.T, status int) refusedProvision {
	t.Helper()
	sequence := storedObjectSequence.Add(1)
	f := refusedProvision{refusing: testOnChainID(t, 151000+sequence), creates: new(atomic.Int64)}
	acceptedDataSet := testOnChainID(t, 152000+sequence).SDK()
	refusing := &testutil.MockStorageTarget{
		ProviderIDValue: f.refusing.SDK(),
		CreateDataSetFunc: func(context.Context, *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error) {
			f.creates.Add(1)
			return nil, &pdp.HTTPError{Method: http.MethodPost, URL: "https://provider.example/pdp/data-sets", StatusCode: status}
		},
		FindDataSetByClientIDFunc: func(context.Context, sdktypes.BigInt) (storage.DataSetRef, bool, error) {
			return storage.DataSetRef{}, false, nil
		},
	}
	f.runtime = newHandlerTestRuntime(t, handlerRuntimeOptions{
		storage: &testutil.MockStorageClient{OpenProviderTargetFunc: func(_ context.Context, id sdktypes.BigInt, _ storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
			if id.Equal(f.refusing.SDK()) {
				return refusing, nil
			}
			return &testutil.MockStorageTarget{ProviderIDValue: id, DataSetIDValue: &acceptedDataSet, ClientDataSetIDValue: sdktypes.NewBigInt(7)}, nil
		}},
		policy: cache.EvictionPolicyNone,
	})
	seedProviderSelection(t, f.runtime, f.refusing.SDK())
	f.bucket, f.task = f.provision(t, fmt.Sprintf("refused-provision-%d", sequence))
	return f
}

func (f refusedProvision) provision(t *testing.T, name string) (*model.Bucket, *model.Task) {
	t.Helper()
	bucket := &model.Bucket{Name: name, Status: model.BucketStatusProvisioning, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := f.runtime.repos.Buckets.Create(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	row, _, err := f.runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{
		Type:  model.TaskTypeBucketProvision,
		Input: bucketlifecycle.ProvisionInput{BucketID: bucket.ID, Copies: bucket.DefaultCopies},
	})
	if err != nil {
		t.Fatal(err)
	}
	return bucket, row
}

// waitForRefusedProvider waits until provisioning reports that it skipped the
// refusing provider and has no other provider to plan.
func (f refusedProvision) waitForRefusedProvider(t *testing.T, taskID int64) {
	t.Helper()
	waitForTask(t, f.runtime.repos, taskID, func(*model.Task) bool {
		reports := providerSelectionReports(t, f.runtime, taskID)
		if len(reports) == 0 {
			return false
		}
		for _, rejection := range reports[len(reports)-1].Rejections {
			if rejection.ProviderID.Equal(f.refusing) && rejection.Reason == "creation_refused" {
				return true
			}
		}
		return false
	}, 15*time.Second)
}

func (f refusedProvision) currentBinding(t *testing.T, bucketID int64) *model.StorageDataSet {
	t.Helper()
	bindings, err := f.runtime.repos.Contents.ListDataSetBindings(t.Context(), bucketID)
	if err != nil {
		t.Fatal(err)
	}
	var current *model.StorageDataSet
	for i := range bindings {
		if bindings[i].IsCurrent {
			if current != nil {
				t.Fatalf("bucket %d has more than one current generation: %#v", bucketID, bindings)
			}
			current = &bindings[i]
		}
	}
	return current
}

func TestBucketProvisionReplacesARefusedProvider(t *testing.T) {
	f := newRefusedProvision(t, http.StatusForbidden)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	f.waitForRefusedProvider(t, f.task.ID)
	refused := f.currentBinding(t, f.bucket.ID)
	if refused == nil || !refused.ProviderID.Equal(f.refusing) || refused.EnsureTaskID == nil {
		t.Fatalf("refused generation lost its slot with no provider to take it: %#v", refused)
	}

	accepting := testOnChainID(t, 153000+storedObjectSequence.Add(1))
	seedProviderSelection(t, f.runtime, accepting.SDK())
	wakeTask(t, f.runtime, f.task.ID)
	waitForTask(t, f.runtime.repos, f.task.ID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted }, 15*time.Second)

	bucket, err := f.runtime.repos.Buckets.GetByID(t.Context(), f.bucket.ID)
	current := f.currentBinding(t, f.bucket.ID)
	if err != nil || bucket.Status != model.BucketStatusReady || current == nil || !current.ProviderID.Equal(accepting) || current.Status != model.StorageDataSetStatusReady {
		t.Fatalf("bucket did not move to the accepting provider: bucket=%#v current=%#v err=%v", bucket, current, err)
	}
	ended, err := f.runtime.repos.Contents.GetDataSetBindingByID(t.Context(), refused.ID)
	if err != nil || ended.IsCurrent || ended.Status != model.StorageDataSetStatusRetired || ended.EnsureTaskID != nil || f.creates.Load() != 1 {
		t.Fatalf("refused generation was not ended: %#v creates=%d err=%v", ended, f.creates.Load(), err)
	}
	settled, err := f.runtime.repos.Tasks.GetByID(t.Context(), *refused.EnsureTaskID)
	if err != nil || settled.Status != model.TaskStatusFailed || settled.AcknowledgedAt == nil {
		t.Fatalf("refused create task still needs an operator: %#v err=%v", settled, err)
	}
}

func TestRefreshedInventoryStillSkipsARefusedProvider(t *testing.T) {
	sequence := storedObjectSequence.Add(1)
	providerID := testOnChainID(t, 156000+sequence)
	checker := &selectionHealthChecker{check: func(checkedAt time.Time) ([]observability.ProviderState, error) {
		return []observability.ProviderState{selectionProviderState(providerID, checkedAt)}, nil
	}}
	dataSetID := testOnChainID(t, 157000+sequence).SDK()
	f := refusedProvision{refusing: providerID, runtime: newHandlerTestRuntime(t, handlerRuntimeOptions{
		providerTier: providerselect.TierNone, observabilityChecker: checker, policy: cache.EvictionPolicyNone,
		storage: &testutil.MockStorageClient{OpenProviderTargetFunc: func(_ context.Context, id sdktypes.BigInt, _ storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
			return &testutil.MockStorageTarget{ProviderIDValue: id, DataSetIDValue: &dataSetID, ClientDataSetIDValue: sdktypes.NewBigInt(7)}, nil
		}},
	})}
	seedProviderSelectionSpeed(t, f.runtime, providerID)
	ctx := t.Context()
	elsewhere := &model.Bucket{Name: fmt.Sprintf("refused-elsewhere-%d", sequence), Status: model.BucketStatusProvisioning, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := f.runtime.repos.Buckets.Create(ctx, elsewhere); err != nil {
		t.Fatal(err)
	}
	refused, err := f.runtime.repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: elsewhere.ID, ProviderID: providerID, CopyIndex: 0})
	if err != nil {
		t.Fatal(err)
	}
	clientID := testOnChainID(t, 158000+sequence)
	evidence, err := json.Marshal(model.DataSetCreationRejection{
		Version: model.DataSetCreationRejectionVersion, StatusCode: http.StatusForbidden, RejectedAt: time.Now().UTC(), ClientDataSetID: clientID,
		Payer: testutil.DefaultContextIdentity.Payer, ChainID: uint64(testutil.DefaultContextIdentity.ChainID),
		RecordKeeper: testutil.DefaultContextIdentity.RecordKeeper, ServiceURL: "https://provider.example",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.runtime.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
		Set("client_data_set_id = ?", clientID).Set("creation_rejection = ?", json.RawMessage(evidence)).
		Where("id = ?", refused.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}

	bucket, row := f.provision(t, fmt.Sprintf("refreshed-inventory-%d", sequence))
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)
	f.waitForRefusedProvider(t, row.ID)
	if current := f.currentBinding(t, bucket.ID); current != nil || checker.calls.Load() == 0 {
		t.Fatalf("refresh brought back a provider inside its refusal window: current=%#v refreshes=%d", current, checker.calls.Load())
	}
}

func TestBucketProvisionKeepsARefusedRequiredProvider(t *testing.T) {
	f := newRefusedProvision(t, http.StatusForbidden)
	unlisted := testOnChainID(t, 154000+storedObjectSequence.Add(1))
	now := time.Now().UTC()
	if err := f.runtime.repos.Observability.UpsertProviderObservation(t.Context(), now, selectionProviderState(unlisted, now)); err != nil {
		t.Fatal(err)
	}
	seedProviderSelectionSpeed(t, f.runtime, unlisted)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	f.waitForRefusedProvider(t, f.task.ID)
	current := f.currentBinding(t, f.bucket.ID)
	if current == nil || !current.ProviderID.Equal(f.refusing) {
		t.Fatalf("a provider outside the required tier took the refused slot: %#v", current)
	}
}

func TestCreationRefusalReachesOtherBucketsOnlyForProviderPolicy(t *testing.T) {
	for _, tc := range []struct {
		status      int
		otherBucket bool
	}{
		{status: http.StatusBadRequest, otherBucket: false},
		{status: http.StatusForbidden, otherBucket: true},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			f := newRefusedProvision(t, tc.status)
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			f.waitForRefusedProvider(t, f.task.ID)

			other, otherTask := f.provision(t, f.bucket.Name+"-other")
			if tc.otherBucket {
				f.waitForRefusedProvider(t, otherTask.ID)
				if f.creates.Load() != 1 || f.currentBinding(t, other.ID) != nil {
					t.Fatalf("another bucket used a provider that refuses every bucket: creates=%d", f.creates.Load())
				}
				return
			}
			waitForTask(t, f.runtime.repos, otherTask.ID, func(*model.Task) bool { return f.creates.Load() == 2 }, 15*time.Second)
			if current := f.currentBinding(t, other.ID); current == nil || !current.ProviderID.Equal(f.refusing) {
				t.Fatalf("another bucket skipped a provider that refused one request: %#v", current)
			}
		})
	}
}

func TestBucketProvisionRetriesARefusedProviderAfterTheWindow(t *testing.T) {
	f := newRefusedProvision(t, http.StatusForbidden)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)
	f.waitForRefusedProvider(t, f.task.ID)
	refused := f.currentBinding(t, f.bucket.ID)

	expired := time.Now().UTC().Add(-25 * time.Hour).Format(time.RFC3339Nano)
	if _, err := f.runtime.db.NewRaw(`UPDATE storage_data_sets SET creation_rejection = jsonb_set(creation_rejection, '{rejected_at}', to_jsonb(?::text)) WHERE id = ?`, expired, refused.ID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	wakeTask(t, f.runtime, f.task.ID)
	waitForTask(t, f.runtime.repos, f.task.ID, func(*model.Task) bool { return f.creates.Load() == 2 }, 15*time.Second)

	current := f.currentBinding(t, f.bucket.ID)
	ended, err := f.runtime.repos.Contents.GetDataSetBindingByID(t.Context(), refused.ID)
	if err != nil || current == nil || current.ID == refused.ID || !current.ProviderID.Equal(f.refusing) || ended.Status != model.StorageDataSetStatusRetired {
		t.Fatalf("expired refusal did not give the provider a new generation: current=%#v ended=%#v err=%v", current, ended, err)
	}
}

func TestRefusedGenerationKeepsItsSlotWhileSomethingElseOwnsIt(t *testing.T) {
	requireKept := func(t *testing.T, runtime handlerTestRuntime, binding *model.StorageDataSet) {
		t.Helper()
		releasable, err := runtime.repos.Contents.ListReleasableRefusedDataSets(t.Context(), binding.BucketID)
		if err != nil || len(releasable) != 0 {
			t.Fatalf("generation offered for release: %#v err=%v", releasable, err)
		}
		if err := runtime.repos.Contents.ReleaseRefusedDataSetSlot(t.Context(), binding.ID); !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("release = %v, want a conflict", err)
		}
	}
	t.Run("copies", func(t *testing.T) {
		runtime, fixture, _ := refusedDataSetCreation(t, 3, false, http.StatusForbidden)
		runOneStorageTask(t, runtime, fixture.ensureTask, model.TaskStatusFailed)
		requireKept(t, runtime, fixture.binding)
	})
	for _, tc := range []struct {
		name string
		take func(*testing.T, refusedProvision, *model.StorageDataSet)
	}{
		{name: "manual retry", take: func(t *testing.T, f refusedProvision, refused *model.StorageDataSet) {
			if _, err := f.runtime.service.Retry(t.Context(), *refused.EnsureTaskID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "retry failed for another reason", take: func(t *testing.T, f refusedProvision, refused *model.StorageDataSet) {
			next, err := f.runtime.service.Retry(t.Context(), *refused.EnsureTaskID)
			if err != nil {
				t.Fatal(err)
			}
			reason := "attempts_exhausted"
			settleHandlerTaskFixture(t, f.runtime, next.ID, model.TaskStatusFailed, &reason)
		}},
		{name: "replacement", take: func(t *testing.T, f refusedProvision, refused *model.StorageDataSet) {
			if _, _, err := f.runtime.repos.Replacements.Authorize(t.Context(), repository.AuthorizeReplacementInput{
				BucketID: refused.BucketID, SourceDataSetID: refused.ID, SelectionMode: storagereplacement.SelectionModeManual,
				TargetProviderID: testOnChainID(t, 155000+storedObjectSequence.Add(1)), ClientRequestID: "operator-choice",
			}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRefusedProvision(t, http.StatusForbidden)
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			f.waitForRefusedProvider(t, f.task.ID)
			stopHandlerEngine(t, cancel, done)
			refused := f.currentBinding(t, f.bucket.ID)
			tc.take(t, f, refused)
			requireKept(t, f.runtime, refused)
		})
	}
}
