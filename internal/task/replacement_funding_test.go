package task_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
)

func TestReplacementFundingBeforeDataSetCreation(t *testing.T) {
	ctx := t.Context()
	client := &testutil.MockStorageClient{}
	f := newReplacementSourceFixture(t, handlerRuntimeOptions{storage: client})
	providerID, dataSetID := f.id(5), f.id(6)
	target := testutil.NewMockProviderTarget(providerID.SDK(), storage.NewProviderContextOptions{})
	client.OpenProviderTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
		return target, nil
	}
	var quotes, sends int
	var landed bool
	var clientID string
	var quoteErr error
	costs := &sdkcosts.MultiContextCosts{DepositNeeded: big.NewInt(1e18)}
	client.PrepareUploadFunc = func(_ context.Context, size uint64, targets []synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
		quotes++
		if size != 127 || len(targets) != 1 || targets[0] != target {
			t.Errorf("replacement estimate = %d bytes for %v, want 127 bytes for the replacement provider", size, targets)
		}
		return costs, quoteErr
	}
	target.CreateDataSetFunc = func(_ context.Context, options *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error) {
		sends++
		clientID = options.ClientDataSetID.String()
		return nil, errors.New("lost create response")
	}
	target.FindDataSetByClientIDFunc = func(_ context.Context, id sdktypes.BigInt) (storage.DataSetRef, bool, error) {
		if id.String() != clientID {
			t.Errorf("lookup client ID = %s, want %s", id, clientID)
		}
		if !landed {
			return storage.DataSetRef{}, false, nil
		}
		ref, err := storage.NewDataSetRef(providerID.SDK(), dataSetID.SDK(), id)
		return ref, err == nil, err
	}
	replacement, _, err := f.runtime.repos.Replacements.Authorize(ctx, repository.AuthorizeReplacementInput{
		BucketID: f.bucket.ID, SourceDataSetID: f.source.ID, SelectionMode: storagereplacement.SelectionModeManual,
		TargetProviderID: providerID, ClientRequestID: f.bucket.Name,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, _, err := f.runtime.service.EnqueueTx(ctx, taskengine.EnqueueRequest{
		Type:  model.TaskTypeProviderReplacementCoordinate,
		Input: storagereplacement.CoordinateInput{ReplacementID: replacement.ID, Generation: replacement.TaskGeneration},
	}, func(ctx context.Context, repos *repository.Repositories, task *model.Task, _ bool) error {
		return repos.Replacements.BindTask(ctx, replacement.ID, replacement.TaskGeneration, task.ID)
	})
	if err != nil {
		t.Fatal(err)
	}
	runStorageTaskClaims(t, f.runtime, coordinator, model.TaskStatusPending, 1)
	binding := func() *model.StorageDataSet {
		t.Helper()
		row, err := f.runtime.repos.Contents.GetDataSetBindingByID(ctx, replacement.TargetDataSetID)
		if err != nil || row == nil {
			t.Fatalf("target binding = %#v, %v", row, err)
		}
		return row
	}
	id := binding().EnsureTaskID
	if id == nil {
		t.Fatal("coordinator did not schedule data set creation")
	}
	task, err := f.runtime.repos.Tasks.GetByID(ctx, *id)
	if err != nil {
		t.Fatal(err)
	}
	task = runStorageTaskClaims(t, f.runtime, task, model.TaskStatusPending, 1)
	if derefTaskField(task.WaitReason) != "funding" || !strings.Contains(derefTaskField(task.StatusMessage), "1 USDFC") ||
		task.RetryCount != 0 || len(task.Checkpoint) != 0 || task.WorkStartedAt != nil || binding().ClientDataSetID != nil || sends != 0 || quotes != 1 {
		t.Fatalf("before deposit: %s, quotes=%d sends=%d", describeTask(task), quotes, sends)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, *task.StatusMessage)

	costs = &sdkcosts.MultiContextCosts{Ready: true}
	task = runStorageTaskClaims(t, f.runtime, task, model.TaskStatusPending, 1)
	if sends != 1 || quotes != 2 || task.RetryCount != 1 || task.ResumeMode != model.TaskResumeModeRecover {
		t.Fatalf("after deposit: %s, quotes=%d sends=%d", describeTask(task), quotes, sends)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, "")
	costs = &sdkcosts.MultiContextCosts{NeedsFWSSMaxApproval: true}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = jsonb_set(checkpoint_json, '{next_resend_at}', to_jsonb(now() - interval '1 minute')) WHERE id = ?`, task.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	task = runStorageTaskClaims(t, f.runtime, task, model.TaskStatusPending, 1)
	if task.ResumeMode != model.TaskResumeModeExecute || quotes != 2 {
		t.Fatalf("read-only recovery: %s, quotes=%d", describeTask(task), quotes)
	}
	previous := task.Checkpoint
	task = runStorageTaskClaims(t, f.runtime, task, model.TaskStatusPending, 1)
	if derefTaskField(task.WaitReason) != "funding" || !strings.Contains(derefTaskField(task.StatusMessage), "approval") ||
		task.RetryCount != 1 || !bytes.Equal(task.Checkpoint, previous) || sends != 1 || quotes != 3 {
		t.Fatalf("before approval: %s, quotes=%d sends=%d", describeTask(task), quotes, sends)
	}
	quoteErr = errors.New("pricing RPC unavailable")
	task = runStorageTaskClaims(t, f.runtime, task, model.TaskStatusPending, 1)
	if task.RetryCount != 2 || !bytes.Equal(task.Checkpoint, previous) || sends != 1 || quotes != 4 {
		t.Fatalf("pricing error: %s, quotes=%d sends=%d", describeTask(task), quotes, sends)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, "")
	landed = true
	runStorageTaskClaims(t, f.runtime, task, model.TaskStatusCompleted, 1)
	if sends != 1 || quotes != 4 || binding().Status != model.StorageDataSetStatusReady {
		t.Fatalf("late confirmation: quotes=%d sends=%d, want no further estimate or resend", quotes, sends)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, "")
}

func TestCurrentDataSetCreationDoesNotRepeatFundingCheck(t *testing.T) {
	client := &testutil.MockStorageClient{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{storage: client})
	providerID, dataSetID := testOnChainID(t, 6101), testOnChainID(t, 6201)
	target := chainRecordsCreatedDataSets(&testutil.MockStorageTarget{
		ProviderIDValue: providerID.SDK(),
		CreateDataSetFunc: func(_ context.Context, options *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error) {
			ref, err := storage.NewDataSetRef(providerID.SDK(), dataSetID.SDK(), *options.ClientDataSetID)
			return &storage.CreateDataSetResult{DataSet: ref}, err
		},
	})
	client.OpenProviderTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
		return target, nil
	}
	client.PrepareUploadFunc = func(context.Context, uint64, []synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
		return nil, errors.New("unexpected second funding check")
	}
	fixture := seedDataSetEnsure(t, runtime, providerID, "current-data-set")
	runStorageTaskClaims(t, runtime, fixture.ensureTask, model.TaskStatusCompleted, 1)
}

func checkReplacementFunding(t *testing.T, runtime handlerTestRuntime, id int64, want string) storagereplacement.ProgressSnapshot {
	t.Helper()
	progress, err := runtime.repos.Replacements.ReplacementProgresses(t.Context(), []int64{id})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := progress[id]
	if !ok {
		t.Fatalf("missing progress for replacement %d", id)
	}
	if want == "" && got.FundingWaitMessage != nil || want != "" && derefTaskField(got.FundingWaitMessage) != want {
		t.Fatalf("replacement %d funding message = %q, want %q", id, derefTaskField(got.FundingWaitMessage), want)
	}
	return got
}

func TestReplacementFundingProgressFollowsPendingItems(t *testing.T) {
	ctx := t.Context()
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{})
	copyRow, _, pipeline := seedReplacementPullTarget(t, runtime, true)
	rows, err := runtime.repos.Replacements.ListForBucket(ctx, copyRow.BucketID, 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("replacement list = %#v, %v", rows, err)
	}
	id := rows[0].ID
	if err := runtime.repos.Contents.MarkUploadCopyPieceReady(ctx, repository.MarkUploadCopyPieceReadyInput{
		StorageCopyID: copyRow.ID, ContentID: copyRow.ContentID, CopyIndex: copyRow.CopyIndex,
		PieceCID: pipeline.pieceCID.String(),
	}); err != nil {
		t.Fatal(err)
	}
	f := registrationFixture{runtime: runtime, dataSet: &model.StorageDataSet{ID: copyRow.StorageDataSetID}, copies: []*model.StorageCopy{copyRow}}
	_, taskID := f.collect(t)
	const message = "Waiting for approval for storage payments"
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET wait_reason = 'funding', status_message = ?, retry_count = 1,
		available_at = now() + interval '1 minute' WHERE id = ?`, message, taskID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	progress := checkReplacementFunding(t, runtime, id, message)
	if progress.ItemsTotal != 1 || progress.ItemsActive != 1 || progress.ItemsRetrying != 0 || progress.NextRetryAt != nil {
		t.Fatalf("a previous retry was counted as a funding failure: %#v", progress)
	}
	if _, err := runtime.db.NewRaw(`UPDATE storage_replacement_items SET status = 'cancelled' WHERE replacement_id = ?`, id).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	checkReplacementFunding(t, runtime, id, "")
	if _, err := runtime.db.NewRaw(`DELETE FROM storage_replacement_items WHERE replacement_id = ?`, id).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	checkReplacementFunding(t, runtime, id, "")
}

func TestReplacementFundingProgressFollowsSignedSourceWrites(t *testing.T) {
	ctx := t.Context()
	f := newRegistrationFixture(t, 2, nil, 0)
	member := f.copies[0]
	requestID, taskID := f.collectAt(t, "signed", member.CreatedAt, member)
	_, collectingTask := f.collectAt(t, "unsigned", member.CreatedAt, f.copies[1])
	if _, err := f.runtime.repos.Contents.SealCommitRequest(ctx, repository.SealCommitRequestInput{
		RequestID: requestID, TaskID: taskID, ExtraDataHex: hex.EncodeToString(testutil.CommitExtraData(51)),
		Members: []repository.SealMember{{CopyID: member.ID, ContentID: member.ContentID, PieceCID: f.pieceCID(t, member)}},
	}); err != nil {
		t.Fatal(err)
	}
	const message = "Waiting for a deposit of 1 USDFC"
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET wait_reason = 'funding', status_message = ? WHERE id IN (?, ?)`, message, taskID, collectingTask).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	replacement, _, err := f.runtime.repos.Replacements.Authorize(ctx, repository.AuthorizeReplacementInput{
		BucketID: f.dataSet.BucketID, SourceDataSetID: f.dataSet.ID, SelectionMode: storagereplacement.SelectionModeManual,
		TargetProviderID: testOnChainID(t, 910001), ClientRequestID: "replacement-source-funding",
	})
	if err != nil {
		t.Fatal(err)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, "")
	if err := markTestDataSetReady(t, f.runtime, ctx, repository.MarkDataSetReadyInput{
		ID: replacement.TargetDataSetID, DataSetID: testOnChainID(t, 910002),
	}); err != nil {
		t.Fatal(err)
	}
	if err := activateReplacement(t, f.runtime, replacement.ID); err != nil {
		t.Fatal(err)
	}
	progress := checkReplacementFunding(t, f.runtime, replacement.ID, message)
	if progress.ItemsTotal != 0 {
		t.Fatalf("source writes counted as migration items: %#v", progress)
	}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET wait_reason = 'provider_confirmation' WHERE id = ?`, taskID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	checkReplacementFunding(t, f.runtime, replacement.ID, "")
}
