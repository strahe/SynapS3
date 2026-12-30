package task_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uptrace/bun"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/testwait"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
)

// sendOutcome is what the provider does with one add-pieces submission.
type sendOutcome int

const (
	// sendAccept lands every piece at consecutive IDs and reports it.
	sendAccept sendOutcome = iota
	// sendRefuse answers 4xx before sending any transaction.
	sendRefuse
	// sendLost loses the reply; nothing landed.
	sendLost
	// sendLandedLost lands every piece but loses the reply.
	sendLandedLost
	// sendSpentElsewhere reports a transaction, but the chain spent the
	// request's nonce on another data set.
	sendSpentElsewhere
	// sendAcceptUnlanded reports a transaction that never lands.
	sendAcceptUnlanded
)

// registrationProvider is a provider that registers whole requests. Each send
// follows the next scripted outcome, and accepts once the script runs out.
type registrationProvider struct {
	t      *testing.T
	target *testutil.MockStorageTarget
	nonces *testutil.MockCommitNonces
	mu     sync.Mutex
	script []sendOutcome
	sends  [][]cid.Cid
	extras [][]byte
	nextID uint64
	landed map[string][]sdktypes.BigInt
	// spendFirstNonce makes the chain spend the first signed nonce on another
	// data set before it is ever sent.
	spendFirstNonce bool
	// maxSigned refuses to sign requests of more pieces, as the SDK does with
	// one that does not fit an add-pieces message.
	maxSigned int
	// statusDown makes the provider's status endpoint fail.
	statusDown bool
	signed     int
	dataSet    sdktypes.BigInt
}

func newRegistrationProvider(t *testing.T, providerID, dataSetID, clientID sdktypes.BigInt, nonces *testutil.MockCommitNonces) *registrationProvider {
	p := &registrationProvider{
		t: t, nonces: nonces, nextID: 100,
		landed: make(map[string][]sdktypes.BigInt), dataSet: dataSetID,
	}
	p.target = testutil.NewMockDataSetTarget(providerID, dataSetID, nil)
	p.target.ClientDataSetIDValue = clientID
	var nonce uint64 = 40
	p.target.PresignForCommitFunc = func(_ context.Context, pieces []storage.PieceInput) ([]byte, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.maxSigned > 0 && len(pieces) > p.maxSigned {
			return nil, fmt.Errorf("%w: %d pieces do not fit one request", storage.ErrInvalidArgument, len(pieces))
		}
		nonce++
		extra := testutil.CommitExtraData(nonce)
		p.signed++
		if p.spendFirstNonce && p.signed == 1 {
			p.nonces.ConsumeRequest(extra, sdktypes.NewBigInt(9999), 1, len(pieces))
		}
		return extra, nil
	}
	p.target.SubmitCommitFunc = func(_ context.Context, request storage.CommitRequest) (*storage.CommitSubmission, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		pieces := pieceCIDsOf(request.Pieces)
		p.sends = append(p.sends, pieces)
		p.extras = append(p.extras, append([]byte(nil), request.ExtraData...))
		outcome := sendAccept
		if len(p.script) > 0 {
			outcome, p.script = p.script[0], p.script[1:]
		}
		switch outcome {
		case sendRefuse:
			return nil, &pdp.HTTPError{StatusCode: 400, Body: "try again"}
		case sendLost:
			return nil, &pdp.HTTPError{StatusCode: 502, Body: "bad gateway"}
		case sendSpentElsewhere:
			p.nonces.ConsumeRequest(request.ExtraData, sdktypes.NewBigInt(9999), 1, len(pieces))
		case sendAcceptUnlanded:
		default:
			p.nonces.ConsumeRequest(request.ExtraData, p.dataSet, p.nextID, len(pieces))
		}
		tx := fmt.Sprintf("0x%064x", len(p.sends))
		ids := make([]sdktypes.BigInt, len(pieces))
		for i := range ids {
			ids[i] = sdktypes.NewBigInt(p.nextID + uint64(i))
		}
		p.nextID += uint64(len(pieces))
		p.landed[tx] = ids
		if outcome == sendLandedLost {
			return nil, &pdp.HTTPError{StatusCode: 502, Body: "bad gateway"}
		}
		ref, _ := p.target.DataSetRef()
		submission := storage.CommitSubmission{
			Kind: storage.CommitKindAddPieces, TransactionID: tx, StatusURL: p.target.ServiceURL() + "/status/" + tx,
			DataSet: &ref, PieceCIDs: pieces,
		}
		request.OnSubmitted(submission)
		return &submission, nil
	}
	p.target.GetCommitStatusFunc = func(_ context.Context, statusURL string) (*storage.CommitStatus, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.statusDown {
			return nil, &pdp.HTTPError{StatusCode: 503, Body: "unavailable"}
		}
		tx := strings.TrimPrefix(statusURL, p.target.ServiceURL()+"/status/")
		ref, _ := p.target.DataSetRef()
		return &storage.CommitStatus{
			Kind: storage.CommitKindAddPieces, State: storage.CommitStateConfirmed, TransactionID: tx,
			ConfirmedTransactionID: tx,
			DataSet:                &ref, PieceIDs: p.landed[tx],
		}, nil
	}
	return p
}

func pieceCIDsOf(pieces []storage.PieceInput) []cid.Cid {
	out := make([]cid.Cid, len(pieces))
	for i, piece := range pieces {
		out[i] = piece.PieceCID
	}
	return out
}

func (p *registrationProvider) sent() ([][]cid.Cid, [][]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][]cid.Cid(nil), p.sends...), append([][]byte(nil), p.extras...)
}

// sameSends reports whether every send carried the first one's pieces, in
// order, under the first one's signature.
func sameSends(sends [][]cid.Cid, extras [][]byte) bool {
	for i := range sends {
		if len(sends[i]) != len(sends[0]) || !bytes.Equal(extras[i], extras[0]) {
			return false
		}
		for j := range sends[i] {
			if !sends[i][j].Equals(sends[0][j]) {
				return false
			}
		}
	}
	return true
}

// wakeCommitTasks wakes observations without bypassing failure backoff.
func wakeCommitTasks(t *testing.T, runtime handlerTestRuntime) {
	t.Helper()
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE type = ? AND status = 'pending' AND wait_reason IS NOT NULL`,
		time.Now().Add(-time.Second), model.TaskTypeStorageCommit).Exec(t.Context()); err != nil {
		t.Fatalf("wake registration tasks: %v", err)
	}
}

// awaitCommitTransition is awaitTransition that keeps waking registration tasks.
func awaitCommitTransition(t *testing.T, runtime handlerTestRuntime, id int64, match func(*model.Task) bool) *model.Task {
	t.Helper()
	return awaitCommitSettlement(t, runtime, id, match).Task
}

func awaitCommitSettlement(t *testing.T, runtime handlerTestRuntime, id int64, match func(*model.Task) bool) testutil.Settlement {
	t.Helper()
	return awaitSettlement(t, runtime, id, func() { wakeCommitTasks(t, runtime) }, match)
}

// awaitCopiesCommitted waits until every copy is committed, waking
// registration tasks meanwhile.
func awaitCopiesCommitted(t *testing.T, runtime handlerTestRuntime, copies []*model.StorageCopy) {
	t.Helper()
	deadline := time.NewTimer(testwait.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(handlerTestPollInterval)
	defer ticker.Stop()
	for {
		notify := runtime.settled.Notify()
		committed := 0
		for _, copyRow := range copies {
			if loadCopy(t, runtime, copyRow.ID).Status == model.StorageCopyStatusCommitted {
				committed++
			}
		}
		if committed == len(copies) {
			return
		}
		wakeCommitTasks(t, runtime)
		select {
		case <-notify:
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("%d of %d copies committed", committed, len(copies))
		}
	}
}

func loadCopy(t *testing.T, runtime handlerTestRuntime, id int64) *model.StorageCopy {
	t.Helper()
	copyRow, err := runtime.repos.Contents.GetUploadCopyByID(t.Context(), id)
	if err != nil || copyRow == nil {
		t.Fatalf("load copy %d: %v", id, err)
	}
	return copyRow
}

type registrationFixture struct {
	runtime  handlerTestRuntime
	provider *registrationProvider
	dataSet  *model.StorageDataSet
	copies   []*model.StorageCopy
}

// newRegistrationFixture seeds a data set and n contents whose single copies
// finished transferring to it.
func newRegistrationFixture(t *testing.T, n int, parked synapse.ParkedPieceChecker, maxWait time.Duration, configure ...func(*handlerRuntimeOptions)) registrationFixture {
	t.Helper()
	ctx := t.Context()
	storageClient := &testutil.MockStorageClient{}
	nonces := &testutil.MockCommitNonces{}
	options := handlerRuntimeOptions{
		storage: storageClient, policy: cache.EvictionPolicyNone, commitNonces: nonces, parkedPieces: parked,
		commitMaxWait: maxWait,
	}
	for _, configure := range configure {
		configure(&options)
	}
	runtime := newHandlerTestRuntime(t, options)
	sequence := storedObjectSequence.Add(1)
	bucket := &model.Bucket{Name: fmt.Sprintf("registration-%d", sequence), Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := runtime.repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	providerID := testOnChainID(t, 5000+sequence)
	dataSetID := testOnChainID(t, 6000+sequence)
	clientID := testOnChainID(t, 7000+sequence)
	var copies []*model.StorageCopy
	var binding *model.StorageDataSet
	for i := range n {
		content, err := runtime.repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
			BucketID: bucket.ID, ContentSize: 128,
			Checksum: testutil.StorageChecksum(fmt.Sprintf("registration-%d-%d", sequence, i)), RequestedCopies: 1,
		})
		if err != nil {
			t.Fatalf("EnsureContent: %v", err)
		}
		version := &model.ObjectVersion{
			VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: fmt.Sprintf("object-%d", i),
			ContentID: &content.ID, Size: 128, ETag: fmt.Sprintf("etag-%d", i), ContentType: "application/octet-stream",
		}
		if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
			t.Fatalf("create version: %v", err)
		}
		if binding == nil {
			binding, err = runtime.repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
				BucketID: bucket.ID, ProviderID: providerID, CopyIndex: 0, CreatedByContentID: content.ID,
			})
			if err != nil {
				t.Fatalf("EnsureDataSetBinding: %v", err)
			}
			if err := markTestDataSetReady(t, runtime, ctx, repository.MarkDataSetReadyInput{
				ID: binding.ID, DataSetID: dataSetID, ClientDataSetID: &clientID,
			}); err != nil {
				t.Fatalf("MarkDataSetReady: %v", err)
			}
			binding.DataSetID, binding.ClientDataSetID = &dataSetID, &clientID
		}
		if err := runtime.repos.Contents.CreateUploadCopiesForBindings(ctx, content.ID, []repository.UploadCopyBindingInput{{
			StorageDataSetID: binding.ID, CopyIndex: 0, TransferMethod: model.StorageCopyTransferMethodIngress, ProviderID: providerID,
		}}); err != nil {
			t.Fatalf("CreateUploadCopiesForBindings: %v", err)
		}
		copyRow, err := runtime.repos.Contents.GetUploadCopy(ctx, content.ID, 0)
		if err != nil || copyRow == nil {
			t.Fatalf("GetUploadCopy = %#v, %v", copyRow, err)
		}
		pieceCID := testPieceCID(t, fmt.Sprintf("registration-piece-%d-%d", sequence, i))
		if err := runtime.repos.Contents.MarkUploadCopyPieceReady(ctx, repository.MarkUploadCopyPieceReadyInput{
			StorageCopyID: copyRow.ID, ContentID: content.ID, CopyIndex: 0, PieceCID: pieceCID.String(), RequireEligibleCopy: true,
		}); err != nil {
			t.Fatalf("MarkUploadCopyPieceReady: %v", err)
		}
		copies = append(copies, copyRow)
	}
	provider := newRegistrationProvider(t, providerID.SDK(), dataSetID.SDK(), clientID.SDK(), nonces)
	storageClient.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
		return provider.target, nil
	}
	return registrationFixture{runtime: runtime, provider: provider, dataSet: binding, copies: copies}
}

// collect puts every seeded copy into one collecting request driven by a new
// task.
func (f registrationFixture) collect(t *testing.T) (string, int64) {
	return f.collectAt(t, fmt.Sprintf("registration-%d", f.dataSet.ID), time.Time{}, f.copies...)
}

func (f registrationFixture) collectAt(t *testing.T, requestID string, now time.Time, copies ...*model.StorageCopy) (string, int64) {
	t.Helper()
	ids := make([]int64, len(copies))
	for i, copyRow := range copies {
		ids[i] = copyRow.ID
	}
	// The task and its request commit together, as the Commit handler creates
	// them; a running engine must never claim the task before the request exists.
	var taskID int64
	if err := f.runtime.repos.WithTx(t.Context(), func(tx *repository.Repositories) error {
		taskRow, _, err := f.runtime.service.EnqueueInTransaction(t.Context(), tx, taskengine.EnqueueRequest{
			Type:  model.TaskTypeStorageCommit,
			Input: storagepipeline.CommitRequestInput{RequestID: requestID},
		})
		if err != nil {
			return fmt.Errorf("enqueue commit task: %w", err)
		}
		taskID = taskRow.ID
		return tx.Contents.CreateCollectingCommitRequest(t.Context(), repository.CreateCommitRequestInput{
			RequestID: requestID, TaskID: taskRow.ID, StorageDataSetID: f.dataSet.ID, CopyIDs: ids, Now: now,
		})
	}); err != nil {
		t.Fatalf("collect commit request: %v", err)
	}
	return requestID, taskID
}

func (f registrationFixture) request(t *testing.T, requestID string) *storagecommit.Request {
	t.Helper()
	request, err := f.runtime.repos.Contents.GetCommitRequest(t.Context(), requestID)
	if err != nil {
		t.Fatalf("GetCommitRequest(%s): %v", requestID, err)
	}
	return request
}

func (f registrationFixture) pieceCID(t *testing.T, copyRow *model.StorageCopy) string {
	t.Helper()
	content, err := f.runtime.repos.Contents.GetByID(t.Context(), copyRow.ContentID)
	if err != nil || content.PieceCID == nil {
		t.Fatalf("content %d = %#v, %v", copyRow.ContentID, content, err)
	}
	return *content.PieceCID
}

// makeResendDue ages the request's latest send past any resend delay.
func (f registrationFixture) makeResendDue(t *testing.T, requestID string) {
	t.Helper()
	if _, err := f.runtime.db.NewRaw(`UPDATE storage_commit_requests SET last_sent_at = ? WHERE request_id = ?`,
		time.Now().Add(-time.Hour), requestID).Exec(t.Context()); err != nil {
		t.Fatalf("age latest send: %v", err)
	}
}

// retryRefusedNow makes a refused request's backoff due and wakes its task.
func (f registrationFixture) retryRefusedNow(t *testing.T, requestID string, taskID int64) {
	t.Helper()
	if _, err := f.runtime.db.NewRaw(`UPDATE storage_commit_requests SET retry_at = ? WHERE request_id = ?`, time.Now().Add(-time.Second), requestID).Exec(t.Context()); err != nil {
		t.Fatalf("make retry due: %v", err)
	}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ?`, time.Now().Add(-time.Second), taskID).Exec(t.Context()); err != nil {
		t.Fatalf("wake refused task: %v", err)
	}
}

// finishTransfer records the member's piece as transferred again.
func (f registrationFixture) finishTransfer(t *testing.T, copyRow *model.StorageCopy) {
	t.Helper()
	if err := f.runtime.repos.Contents.MarkUploadCopyPieceReady(t.Context(), repository.MarkUploadCopyPieceReadyInput{
		StorageCopyID: copyRow.ID, ContentID: copyRow.ContentID, CopyIndex: copyRow.CopyIndex,
		PieceCID: f.pieceCID(t, copyRow), RequireEligibleCopy: true,
	}); err != nil {
		t.Fatalf("finish transfer of copy %d: %v", copyRow.ID, err)
	}
}

func TestCollectingCommitKeepsItsWindowAcrossJoinsAndRecovery(t *testing.T) {
	f := newRegistrationFixture(t, 3, nil, 30*time.Minute)
	readyAt := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Minute)
	requestID, taskID := f.collectAt(t, "collecting", readyAt, f.copies[0])
	cancel, done := runHandlerEngine(t, f.runtime)
	defer func() { stopHandlerEngine(t, cancel, done) }()
	collecting := func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == "collecting"
	}
	first := awaitCommitSettlement(t, f.runtime, taskID, collecting)
	if first.Task.RetryCount != 0 || first.Task.ResumeMode != model.TaskResumeModeRecover {
		t.Fatalf("collecting task = %#v, want recovery without retries", first.Task)
	}
	if delay := first.Transition.AvailableAt.Sub(first.Task.UpdatedAt); delay > handlerTestPollInterval {
		t.Fatalf("collection check delay = %s, want engine polling", delay)
	}
	for i, copyRow := range f.copies[1:] {
		joined, _, err := f.runtime.repos.Contents.JoinCollectingCommitRequest(t.Context(), repository.JoinCommitRequestInput{
			CopyID: copyRow.ID, StorageDataSetID: f.dataSet.ID, Now: readyAt.Add(time.Duration(i+1) * time.Minute),
		})
		if err != nil || joined != requestID {
			t.Fatalf("join member = %q, %v, want %s", joined, err, requestID)
		}
	}
	stopHandlerEngine(t, cancel, done)
	stopped, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	engine := newTestEngine(t, f.runtime, testEngineOptions{})
	f.runtime.engine = engine
	wakeCommitTasks(t, f.runtime)
	cancel, done = runHandlerEngine(t, f.runtime)
	recovered := awaitCommitSettlement(t, f.runtime, taskID, func(task *model.Task) bool {
		return collecting(task) && task.ClaimGeneration > stopped.ClaimGeneration
	})
	if recovered.Task.RetryCount != 0 {
		t.Fatalf("recovered retry count = %d, want 0", recovered.Task.RetryCount)
	}
	if delay := recovered.Transition.AvailableAt.Sub(recovered.Task.UpdatedAt); delay > handlerTestPollInterval {
		t.Fatalf("recovered collection check delay = %s, want engine polling", delay)
	}
	members, err := f.runtime.repos.Contents.ListCommitRequestMembers(t.Context(), requestID)
	if err != nil || len(members) != 3 {
		t.Fatalf("recovered members = %#v, %v, want three", members, err)
	}
	if members[0].CommitReadyAt == nil || !members[0].CommitReadyAt.Equal(readyAt) {
		t.Fatalf("oldest ready at = %v, want %s", members[0].CommitReadyAt, readyAt)
	}
	if sends, _ := f.provider.sent(); len(sends) != 0 || f.request(t, requestID).Status != storagecommit.RequestStatusCollecting {
		t.Fatalf("submissions = %v, want the request still collecting", sends)
	}
}

func TestCachePressureSealsAndRecoversWriteCapacity(t *testing.T) {
	for _, policy := range []cache.EvictionPolicy{cache.EvictionPolicyLRU, cache.EvictionPolicyAfterUpload} {
		t.Run(string(policy), func(t *testing.T) {
			fs, err := cache.NewFilesystem(t.TempDir(), 384)
			if err != nil {
				t.Fatal(err)
			}
			f := newRegistrationFixture(t, 2, nil, 30*time.Minute, func(options *handlerRuntimeOptions) {
				options.cache, options.policy, options.maxBytes, options.maxWriteBytes = fs, policy, 384, 256
				options.highPercent, options.lowPercent, options.commitSealOnCachePressure = 90, 50, true
			})
			bucket, err := f.runtime.repos.Buckets.GetByID(t.Context(), f.copies[0].BucketID)
			if err != nil {
				t.Fatal(err)
			}
			for _, copyRow := range f.copies {
				if _, err := fs.Put(t.Context(), bucket.Name, model.ContentCacheKey(copyRow.ContentID), bytes.NewReader(make([]byte, 128)), 128); err != nil {
					t.Fatal(err)
				}
				if err := f.runtime.repos.Objects.RecordContentCacheCommit(t.Context(), copyRow.ContentID, time.Now().Add(-time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			requestID, taskID := f.collect(t)
			if _, err := fs.Put(t.Context(), bucket.Name, "next", bytes.NewReader(make([]byte, 256)), 256); !errors.Is(err, cache.ErrCacheFull) {
				t.Fatalf("admission = %v", err)
			}
			planner, _, err := f.runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{Type: model.TaskTypeCacheCapacityReconcile, Input: taskengine.CycleInput{Cycle: 1}})
			if err != nil {
				t.Fatal(err)
			}
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
			if f.request(t, requestID).Status != storagecommit.RequestStatusConfirmed {
				t.Fatal("partial batch was not confirmed")
			}
			awaitCacheUsage(t, f.runtime, fs.UsedBytes, 128, func() { wakeTask(t, f.runtime, planner.ID) })
			if _, err := fs.Put(t.Context(), bucket.Name, "next", bytes.NewReader(make([]byte, 256)), 256); err != nil {
				t.Fatalf("retry write: %v", err)
			}
		})
	}
}

func TestSafeCleanupKeepsCollectionWindowAndManualSealIgnoresPolicy(t *testing.T) {
	for _, policy := range []cache.EvictionPolicy{cache.EvictionPolicyLRU, cache.EvictionPolicyNone} {
		t.Run(string(policy), func(t *testing.T) {
			fs, err := cache.NewFilesystem(t.TempDir(), 384)
			if err != nil {
				t.Fatal(err)
			}
			f := newRegistrationFixture(t, 1, nil, 30*time.Minute, func(options *handlerRuntimeOptions) {
				options.cache, options.policy, options.maxBytes, options.maxWriteBytes = fs, policy, 384, 128
				options.highPercent, options.lowPercent, options.commitSealOnCachePressure = 90, 50, true
			})
			copyRow := f.copies[0]
			bucket, err := f.runtime.repos.Buckets.GetByID(t.Context(), copyRow.BucketID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.Put(t.Context(), bucket.Name, model.ContentCacheKey(copyRow.ContentID), bytes.NewReader(make([]byte, 128)), 128); err != nil {
				t.Fatal(err)
			}
			if err := f.runtime.repos.Objects.RecordContentCacheCommit(t.Context(), copyRow.ContentID, time.Now()); err != nil {
				t.Fatal(err)
			}
			safe := seedStoredCacheObject(t, f.runtime, 256, time.Now().Add(-time.Hour))
			safeBucket, err := f.runtime.repos.Buckets.GetByID(t.Context(), safe.BucketID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.Put(t.Context(), safeBucket.Name, safe.CacheKey(), bytes.NewReader(make([]byte, 256)), 256); err != nil {
				t.Fatal(err)
			}
			if err := f.runtime.repos.Objects.RecordContentCacheCommit(t.Context(), *safe.ContentID, time.Now().Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
			requestID, taskID := f.collect(t)
			planner, _, err := f.runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{Type: model.TaskTypeCacheCapacityReconcile, Input: taskengine.CycleInput{Cycle: 1}})
			if err != nil {
				t.Fatal(err)
			}
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			waiting := awaitTransition(t, f.runtime, planner.ID, func(task *model.Task) bool {
				if task.ClaimGeneration == 0 {
					return false
				}
				if policy == cache.EvictionPolicyNone {
					return task.Status == model.TaskStatusCompleted
				}
				return task.Status == model.TaskStatusPending
			})
			if policy == cache.EvictionPolicyNone && (waiting.FinishedAt == nil || waiting.RetryCount != 0) {
				t.Fatalf("disabled cleanup did not complete its healthy cycle: %#v", waiting)
			}
			awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.WaitReason != nil && *task.WaitReason == "collecting" })
			if f.request(t, requestID).Status != storagecommit.RequestStatusCollecting {
				t.Fatal("safe cleanup unexpectedly ended collection")
			}
			if _, err := f.runtime.repos.Contents.RequestCommitSeal(t.Context(), requestID); err != nil {
				t.Fatal(err)
			}
			awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
			if f.request(t, requestID).SealRequestedAt != nil {
				t.Fatal("confirmed request retained manual intent")
			}
		})
	}
}

func (f registrationFixture) holdSubmissionSlots(t *testing.T) int64 {
	t.Helper()
	ctx := t.Context()
	readyAt := time.Now().Add(-31 * time.Minute)
	var heldTaskID int64
	for i, copyRow := range f.copies[:4] {
		requestID, taskID := f.collectAt(t, fmt.Sprintf("held-%d", i), readyAt, copyRow)
		claimed, err := f.runtime.repos.Tasks.ClaimNext(ctx, time.Minute, repository.TaskClaimFilter{})
		if err != nil || claimed == nil || claimed.ID != taskID {
			t.Fatalf("claim held task = %#v, %v, want %d", claimed, err, taskID)
		}
		if _, err := f.runtime.repos.Contents.SealCommitRequest(ctx, repository.SealCommitRequestInput{
			RequestID: requestID, TaskID: taskID, ExtraDataHex: fmt.Sprintf("%x", testutil.CommitExtraData(uint64(i+1))),
			Members: []repository.SealMember{{CopyID: copyRow.ID, ContentID: copyRow.ContentID, PieceCID: f.pieceCID(t, copyRow)}},
		}); err != nil {
			t.Fatalf("seal held request: %v", err)
		}
		if err := f.runtime.repos.Contents.BeginCommitSubmission(ctx, repository.BeginCommitSubmissionInput{RequestID: requestID, TaskID: taskID}); err != nil {
			t.Fatalf("begin held submission: %v", err)
		}
		if err := f.runtime.repos.Contents.RecordCommitSubmission(ctx, repository.CommitSubmissionInput{
			CommitSendInput: repository.CommitSendInput{RequestID: requestID, TaskID: taskID, Sends: 1},
			TxHash:          fmt.Sprintf("0xheld-%d", i), StatusURL: fmt.Sprintf("https://provider.example/status/held-%d", i),
		}); err != nil {
			t.Fatalf("record held submission: %v", err)
		}
		// A stopped submitted request still owns its in-flight slot.
		failure := "handler_unavailable"
		if err := f.runtime.repos.Tasks.Settle(ctx, taskID, claimed.ClaimGeneration, repository.TaskTransition{
			Status: model.TaskStatusFailed, ResumeMode: model.TaskResumeModeRecover, FailureReason: &failure,
		}); err != nil {
			t.Fatalf("stop held task: %v", err)
		}
		if i == 0 {
			heldTaskID = taskID
		}
	}
	return heldTaskID
}

type commitQueueSnapshot struct {
	repository.StorageContentRepository
	once     sync.Once
	observed chan struct{}
	release  chan struct{}
}

func (r *commitQueueSnapshot) CommitQueueState(ctx context.Context, dataSetID int64, now time.Time) (repository.CommitQueueState, error) {
	state, err := r.StorageContentRepository.CommitQueueState(ctx, dataSetID, now)
	if err == nil {
		r.once.Do(func() {
			close(r.observed)
			<-r.release
		})
	}
	return state, err
}

func TestReadyCommitQueueWakeAndFallbackDoNotConsumeRetries(t *testing.T) {
	for _, wakeWhileRunning := range []bool{false, true} {
		t.Run(fmt.Sprintf("wake while running=%v", wakeWhileRunning), func(t *testing.T) {
			f := newRegistrationFixture(t, 5, nil, 0)
			heldTaskID := f.holdSubmissionSlots(t)
			requestID, taskID := f.collectAt(t, "ready-queued", time.Now(), f.copies[4])
			if _, err := f.runtime.repos.Contents.SealCommitRequest(t.Context(), repository.SealCommitRequestInput{
				RequestID: requestID, TaskID: taskID, ExtraDataHex: fmt.Sprintf("%x", testutil.CommitExtraData(50)),
				Members: []repository.SealMember{{CopyID: f.copies[4].ID, ContentID: f.copies[4].ContentID, PieceCID: f.pieceCID(t, f.copies[4])}},
			}); err != nil {
				t.Fatal(err)
			}
			snapshot := &commitQueueSnapshot{StorageContentRepository: f.runtime.repos.Contents, observed: make(chan struct{}), release: make(chan struct{})}
			f.runtime.repos.Contents = snapshot
			cancel, done := runHandlerEngine(t, f.runtime)
			t.Cleanup(func() {
				cancel()
				select {
				case <-snapshot.release:
				default:
					close(snapshot.release)
				}
				<-done
			})
			select {
			case <-snapshot.observed:
			case <-time.After(testwait.Timeout):
				t.Fatal("ready registration did not check its submission queue")
			}
			confirm := func() {
				if _, err := f.runtime.repos.Contents.ConfirmCommitRequest(t.Context(), repository.ConfirmCommitRequestInput{
					RequestID: "held-0", TaskID: heldTaskID, FirstPieceID: testOnChainID(t, 50),
					ConfirmedTxHash: "0xheld-0", RetrievalURLs: []string{"https://provider.example/retrieve/held-0"},
				}); err != nil {
					t.Fatal(err)
				}
			}
			if wakeWhileRunning {
				confirm()
			}
			waitStartedAt := time.Now()
			close(snapshot.release)
			settled := awaitSettlement(t, f.runtime, taskID, nil, func(task *model.Task) bool {
				return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == storagecommit.CommitQueueWaitReason
			})
			cancel()
			<-done
			waiting, scheduled := settled.Task, settled.Transition.AvailableAt
			if waiting.ResumeMode != model.TaskResumeModeExecute || waiting.RetryCount != 0 || waiting.WorkStartedAt != nil ||
				len(waiting.Checkpoint) != 0 || scheduled.Before(waitStartedAt.Add(handlerTestPollInterval)) || scheduled.After(time.Now().Add(handlerTestPollInterval)) {
				t.Fatalf("queue wait = %#v scheduled at %s, want unchanged budget and engine polling", waiting, scheduled)
			}
			if sends, _ := f.provider.sent(); len(sends) != 0 || f.provider.nonces.Reads() != 0 {
				t.Fatalf("blocked request sent %d times or read the chain %d times", len(sends), f.provider.nonces.Reads())
			}
			if wakeWhileRunning {
				// Advance the fallback deadline after the earlier wake found Running.
				if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ?`, time.Now().Add(-time.Second), taskID).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				confirm()
				woken, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
				if err != nil || woken.AvailableAt.After(time.Now()) {
					t.Fatalf("confirmation did not wake the ready request: %#v, %v", woken, err)
				}
			}
			resumed := runOneStorageTask(t, f.runtime, waiting, model.TaskStatusPending)
			sends, _ := f.provider.sent()
			if len(sends) != 1 || resumed.RetryCount != 0 || f.request(t, requestID).Sends != 1 {
				t.Fatalf("resumed registration = %#v; sends = %d", resumed, len(sends))
			}
		})
	}
}

func TestCachePressureCollectsWhileSubmissionSlotsAreFull(t *testing.T) {
	for _, limit := range []int{32, 3} {
		t.Run(fmt.Sprintf("max-pieces-%d", limit), func(t *testing.T) {
			ctx := t.Context()
			fs, err := cache.NewFilesystem(t.TempDir(), 384)
			if err != nil {
				t.Fatal(err)
			}
			f := newRegistrationFixture(t, 8, nil, 30*time.Minute, func(options *handlerRuntimeOptions) {
				options.cache, options.policy, options.maxBytes = fs, cache.EvictionPolicyLRU, 384
				options.highPercent, options.lowPercent, options.commitSealOnCachePressure = 90, 50, true
				options.commitMaxPieces = limit
			})
			heldTaskID := f.holdSubmissionSlots(t)
			readyID, readyTaskID := f.collectAt(t, "earlier-ready", time.Now().Add(-time.Second), f.copies[4])
			if _, err := f.runtime.repos.Contents.SealCommitRequest(ctx, repository.SealCommitRequestInput{
				RequestID: readyID, TaskID: readyTaskID, ExtraDataHex: fmt.Sprintf("%x", testutil.CommitExtraData(5)),
				Members: []repository.SealMember{{CopyID: f.copies[4].ID, ContentID: f.copies[4].ContentID, PieceCID: f.pieceCID(t, f.copies[4])}},
			}); err != nil {
				t.Fatal(err)
			}
			bucket, err := f.runtime.repos.Buckets.GetByID(ctx, f.copies[5].BucketID)
			if err != nil {
				t.Fatal(err)
			}
			for _, copyRow := range f.copies[5:] {
				if _, err := fs.Put(ctx, bucket.Name, model.ContentCacheKey(copyRow.ContentID), bytes.NewReader(make([]byte, 128)), 128); err != nil {
					t.Fatal(err)
				}
				if err := f.runtime.repos.Objects.RecordContentCacheCommit(ctx, copyRow.ContentID, time.Now().Add(-time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			requestID, taskID := f.collectAt(t, "pressure-collecting", time.Now(), f.copies[5])
			capacityTask, _, err := f.runtime.service.Enqueue(ctx, taskengine.EnqueueRequest{
				Type:  model.TaskTypeCacheCapacityReconcile,
				Input: taskengine.CycleInput{Cycle: 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ?`, time.Now().Add(-2*time.Hour), capacityTask.ID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			runOneStorageTask(t, f.runtime, capacityTask, model.TaskStatusPending)
			queued, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ?`, time.Now().Add(-time.Hour), taskID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			blocked := runOneStorageTask(t, f.runtime, queued, model.TaskStatusPending)
			if blocked.WaitReason == nil || *blocked.WaitReason != storagecommit.CommitQueueWaitReason {
				t.Fatalf("collection is not queue blocked: %#v", blocked)
			}
			original, err := f.runtime.repos.Contents.GetUploadCopy(ctx, f.copies[5].ContentID, 0)
			if err != nil || original == nil || original.CommitReadyAt == nil {
				t.Fatalf("load original member: %#v, %v", original, err)
			}
			for _, copyRow := range f.copies[6:] {
				runOneStorageTask(t, f.runtime, f.planTransferredCopy(t, copyRow), model.TaskStatusCompleted)
				joined, err := f.runtime.repos.Contents.GetUploadCopy(ctx, copyRow.ContentID, 0)
				if err != nil || joined == nil || joined.CommitRequestID == nil || *joined.CommitRequestID != requestID {
					t.Fatalf("member joined a different batch: copy = %#v, error = %v", joined, err)
				}
				after, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
				if err != nil || !after.AvailableAt.Equal(blocked.AvailableAt) || !after.UpdatedAt.Equal(blocked.UpdatedAt) {
					t.Fatalf("member woke blocked collection: before = %#v, after = %#v, error = %v", blocked, after, err)
				}
				if f.request(t, requestID).Status != storagecommit.RequestStatusCollecting {
					t.Fatal("pressure split the collection while submission slots were full")
				}
			}
			firstMember, err := f.runtime.repos.Contents.GetUploadCopy(ctx, f.copies[5].ContentID, 0)
			if err != nil || firstMember == nil || firstMember.CommitReadyAt == nil || !firstMember.CommitReadyAt.Equal(*original.CommitReadyAt) {
				t.Fatalf("member arrivals reset the collection window: before = %#v, after = %#v, error = %v", original, firstMember, err)
			}
			if sends, _ := f.provider.sent(); len(sends) != 0 {
				t.Fatalf("sent with all submission slots occupied: %v", sends)
			}
			if _, err := f.runtime.repos.Contents.ConfirmCommitRequest(ctx, repository.ConfirmCommitRequestInput{
				RequestID: "held-0", TaskID: heldTaskID, FirstPieceID: testOnChainID(t, 50),
				ConfirmedTxHash: "0xheld-0", RetrievalURLs: []string{"https://provider.example/retrieve/held-0"},
			}); err != nil {
				t.Fatal(err)
			}
			readyTask, err := f.runtime.repos.Tasks.GetByID(ctx, readyTaskID)
			if err != nil {
				t.Fatal(err)
			}
			readyTask = runOneStorageTask(t, f.runtime, readyTask, model.TaskStatusPending)
			if readyTask.WaitReason == nil || *readyTask.WaitReason != "provider_confirmation" {
				t.Fatalf("earlier batch did not submit: %#v", readyTask)
			}
			runOneStorageTask(t, f.runtime, readyTask, model.TaskStatusCompleted)
			unblocked, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
			if err != nil || unblocked.AvailableAt.After(time.Now()) {
				t.Fatalf("queue release did not wake collection: %#v, %v", unblocked, err)
			}
			unblocked = runOneStorageTask(t, f.runtime, unblocked, model.TaskStatusPending)
			if unblocked.ResumeMode != model.TaskResumeModeExecute || unblocked.WaitReason == nil || *unblocked.WaitReason != "safe_to_execute" {
				t.Fatalf("collection did not become ready to seal: %#v", unblocked)
			}
			unblocked = runOneStorageTask(t, f.runtime, unblocked, model.TaskStatusPending)
			if unblocked.WaitReason == nil || *unblocked.WaitReason != "provider_confirmation" {
				t.Fatalf("collection did not submit: %#v", unblocked)
			}
			completed := runOneStorageTask(t, f.runtime, unblocked, model.TaskStatusCompleted)
			sends, _ := f.provider.sent()
			if len(sends) != 2 || len(sends[0]) != 1 || sends[0][0].String() != f.pieceCID(t, f.copies[4]) || len(sends[1]) != 3 {
				t.Fatalf("submissions = %v, want earlier ready followed by the three-member batch", sends)
			}
			for i, piece := range sends[1] {
				if piece.String() != f.pieceCID(t, f.copies[i+5]) {
					t.Fatalf("sent member %d = %s", i, piece)
				}
			}
			final := f.request(t, requestID)
			if completed.RetryCount != 0 || final.Status != storagecommit.RequestStatusConfirmed {
				t.Fatalf("completed batch = %#v, task = %#v", final, completed)
			}
		})
	}
}

func (f registrationFixture) planTransferredCopy(t *testing.T, copyRow *model.StorageCopy) *model.Task {
	t.Helper()
	ctx := t.Context()
	var transferTask *model.Task
	if err := f.runtime.repos.WithTx(ctx, func(repos *repository.Repositories) error {
		generation, err := repos.Contents.NextCopyWorkGeneration(ctx, copyRow.ID)
		if err != nil {
			return err
		}
		task, _, err := f.runtime.service.EnqueueInTransaction(ctx, repos, taskengine.EnqueueRequest{
			Type:  model.TaskTypeStorageTransferPlan,
			Input: storagepipeline.CopyGenerationInput{CopyID: copyRow.ID, Generation: generation},
		})
		if err != nil {
			return err
		}
		transferTask = task
		return repos.Contents.BindCopyTask(ctx, copyRow.ID, generation, task.ID)
	}); err != nil {
		t.Fatal(err)
	}
	return transferTask
}

func (f registrationFixture) queueTransferredCopy(t *testing.T, copyRow *model.StorageCopy) {
	t.Helper()
	task := f.planTransferredCopy(t, copyRow)
	awaitTask(t, f.runtime, task.ID, model.TaskStatusCompleted)
}

func TestCollectingCommitWaitsForSubmissionCapacity(t *testing.T) {
	for _, trigger := range []string{"manual", "full", "timeout", "draining", "zero wait"} {
		t.Run(trigger, func(t *testing.T) {
			maxWait := 30 * time.Minute
			if trigger == "zero wait" {
				maxWait = 0
			}
			f := newRegistrationFixture(t, 6, nil, maxWait, func(options *handlerRuntimeOptions) { options.commitMaxPieces = 2 })
			ctx := t.Context()
			heldTaskID := f.holdSubmissionSlots(t)
			readyAt := time.Now()
			if trigger == "timeout" {
				readyAt = readyAt.Add(-time.Hour)
			}
			copies := f.copies[4:5]
			if trigger == "full" {
				copies = f.copies[4:]
			}
			requestID, taskID := f.collectAt(t, "waiting-to-send", readyAt, copies...)
			if trigger == "manual" {
				if _, err := f.runtime.repos.Contents.RequestCommitSeal(ctx, requestID); err != nil {
					t.Fatal(err)
				}
			}
			if trigger == "draining" {
				if err := f.runtime.repos.Contents.MarkDataSetDraining(ctx, f.dataSet.ID, "replacement in progress"); err != nil {
					t.Fatal(err)
				}
			}
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			waiting := awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
				return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == storagecommit.CommitQueueWaitReason
			})
			if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusCollecting || request.ExtraDataHex != nil || waiting.RetryCount != 0 {
				t.Fatalf("blocked request/task = %#v / %#v", request, waiting)
			}
			if trigger != "full" {
				f.queueTransferredCopy(t, f.copies[5])
			}
			if _, err := f.runtime.repos.Contents.ConfirmCommitRequest(ctx, repository.ConfirmCommitRequestInput{
				RequestID: "held-0", TaskID: heldTaskID, FirstPieceID: testOnChainID(t, 50),
				ConfirmedTxHash: "0xheld-0", RetrievalURLs: []string{"https://provider.example/retrieve/held-0"},
			}); err != nil {
				t.Fatal(err)
			}
			awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
				return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == "provider_confirmation"
			})
			sends, _ := f.provider.sent()
			if len(sends) != 1 || len(sends[0]) != 2 {
				t.Fatalf("submissions = %v, want both collected members together", sends)
			}
		})
	}
}

func TestCollectingCommitJoinAtTransactionLimitWakes(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 30*time.Minute, func(options *handlerRuntimeOptions) { options.commitMaxPieces = 2 })
	_, taskID := f.collectAt(t, "collecting-to-limit", time.Now(), f.copies[0])
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)
	awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == "collecting"
	})
	f.queueTransferredCopy(t, f.copies[1])
	awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == "provider_confirmation"
	})
	if sends, _ := f.provider.sent(); len(sends) != 1 || len(sends[0]) != 2 {
		t.Fatalf("submissions = %v, want both members without waiting for the next poll", sends)
	}
}

func TestCollectingCommitFormsBatchesWhenSlotsOpen(t *testing.T) {
	f := newRegistrationFixture(t, 69, nil, 30*time.Minute)
	ctx := t.Context()
	f.provider.script = []sendOutcome{sendAcceptUnlanded, sendAcceptUnlanded}
	f.holdSubmissionSlots(t)
	requestID, taskID := f.collectAt(t, "large-collection", time.Now(), f.copies[4])
	if _, err := f.runtime.repos.Contents.RequestCommitSeal(ctx, requestID); err != nil {
		t.Fatal(err)
	}
	queued, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ?`, time.Now().Add(-time.Hour), taskID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	blocked := runOneStorageTask(t, f.runtime, queued, model.TaskStatusPending)
	if blocked.WaitReason == nil || *blocked.WaitReason != storagecommit.CommitQueueWaitReason {
		t.Fatalf("collection is not queue blocked: %#v", blocked)
	}
	for _, copyRow := range f.copies[5:] {
		runOneStorageTask(t, f.runtime, f.planTransferredCopy(t, copyRow), model.TaskStatusCompleted)
	}
	members, err := f.runtime.repos.Contents.ListCommitRequestMembers(ctx, requestID)
	if err != nil || len(members) != 65 {
		t.Fatalf("collection = %d members, %v, want 65", len(members), err)
	}
	after, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
	if err != nil || !after.AvailableAt.Equal(blocked.AvailableAt) || !after.UpdatedAt.Equal(blocked.UpdatedAt) {
		t.Fatalf("joins woke queue-blocked collection: %#v, %v", after, err)
	}
	f.provider.mu.Lock()
	signatures := f.provider.signed
	f.provider.mu.Unlock()
	if signatures != 0 {
		t.Fatalf("signatures while slots are full = %d, want none", signatures)
	}
	for batch := range 2 {
		heldID := fmt.Sprintf("held-%d", batch)
		if _, err := f.runtime.repos.Contents.ConfirmCommitRequest(ctx, repository.ConfirmCommitRequestInput{
			RequestID: heldID, TaskID: *f.request(t, heldID).TaskID, FirstPieceID: testOnChainID(t, int64(50+batch)),
			ConfirmedTxHash: "0x" + heldID, RetrievalURLs: []string{"https://provider.example/retrieve/" + heldID},
		}); err != nil {
			t.Fatal(err)
		}
		batchTask, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
		if err != nil || batchTask.AvailableAt.After(time.Now()) {
			t.Fatalf("queue release did not wake batch: %#v, %v", batchTask, err)
		}
		batchTask = runOneStorageTask(t, f.runtime, batchTask, model.TaskStatusPending)
		if batchTask.ResumeMode != model.TaskResumeModeExecute || batchTask.WaitReason == nil || *batchTask.WaitReason != "safe_to_execute" {
			t.Fatalf("batch did not become ready to seal: %#v", batchTask)
		}
		batchTask = runOneStorageTask(t, f.runtime, batchTask, model.TaskStatusPending)
		if batchTask.WaitReason == nil || *batchTask.WaitReason != "provider_confirmation" {
			t.Fatalf("batch did not submit: %#v", batchTask)
		}
		sends, _ := f.provider.sent()
		if len(sends) != batch+1 || len(sends[batch]) != 32 {
			t.Fatalf("submissions = %v, want %d batches of 32", sends, batch+1)
		}
		for i, piece := range sends[batch] {
			if piece.String() != f.pieceCID(t, f.copies[4+batch*32+i]) {
				t.Fatalf("batch %d member %d is out of preparation order", batch, i)
			}
		}
		copyRow, err := f.runtime.repos.Contents.GetUploadCopyByID(ctx, f.copies[4+(batch+1)*32].ID)
		if err != nil || copyRow.CommitRequestID == nil {
			t.Fatalf("spilled membership = %#v, %v", copyRow, err)
		}
		requestID = *copyRow.CommitRequestID
		request := f.request(t, requestID)
		taskID = *request.TaskID
		waitReason := storagecommit.CommitQueueWaitReason
		if batch == 1 {
			waitReason = "collecting"
		}
		spilledTask, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
		if err != nil {
			t.Fatal(err)
		}
		spilledTask = runOneStorageTask(t, f.runtime, spilledTask, model.TaskStatusPending)
		if spilledTask.WaitReason == nil || *spilledTask.WaitReason != waitReason || spilledTask.RetryCount != 0 {
			t.Fatalf("spilled collection scheduling = %#v", spilledTask)
		}
		remaining, err := f.runtime.repos.Contents.ListCommitRequestMembers(ctx, requestID)
		if err != nil || len(remaining) != 65-(batch+1)*32 || request.SealRequestedAt != nil || remaining[0].CommitReadyAt == nil {
			t.Fatalf("spilled collection = %#v, members = %d, %v", request, len(remaining), err)
		}
		original := members[(batch+1)*32]
		if !remaining[0].CommitReadyAt.Equal(*original.CommitReadyAt) {
			t.Fatal("spill reset the preparation time")
		}
	}
}

func TestCommitRequestRegistersEveryMemberInOneSubmission(t *testing.T) {
	f := newRegistrationFixture(t, 3, nil, 30*time.Minute)
	readyAt := time.Now().Add(-31 * time.Minute)
	requestID, taskID := f.collectAt(t, "expired", readyAt, f.copies[0])
	for i, copyRow := range f.copies[1:] {
		joined, _, err := f.runtime.repos.Contents.JoinCollectingCommitRequest(t.Context(), repository.JoinCommitRequestInput{
			CopyID: copyRow.ID, StorageDataSetID: f.dataSet.ID, Now: readyAt.Add(time.Duration(i+1) * time.Second),
		})
		if err != nil || joined != requestID {
			t.Fatalf("join member = %q, %v, want %s", joined, err, requestID)
		}
	}
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	f.requireCommittedBatch(t, requestID)
}

func TestFullCommitBatchPersistsMemberAssignments(t *testing.T) {
	for _, count := range []int{32, 200} {
		t.Run(fmt.Sprintf("%d pieces", count), func(t *testing.T) {
			f := newRegistrationFixture(t, count, nil, 0, func(options *handlerRuntimeOptions) {
				options.commitMaxPieces = count
			})
			requestID, taskID := f.collect(t)
			row, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
			if err != nil {
				t.Fatal(err)
			}
			row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
			reads := f.provider.nonces.Reads()
			wakeTask(t, f.runtime, taskID)
			runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
			if got := f.provider.nonces.Reads() - reads; got != 1 {
				t.Fatalf("confirmation read the nonce %d times, want 1", got)
			}
			f.requireCommittedBatch(t, requestID)
		})
	}
}

func (f registrationFixture) requireCommittedBatch(t *testing.T, requestID string) {
	t.Helper()
	sends, _ := f.provider.sent()
	if len(sends) != 1 {
		t.Fatalf("submissions = %d, want 1", len(sends))
	}
	if len(sends[0]) != len(f.copies) {
		t.Fatalf("submitted pieces = %d, want %d", len(sends[0]), len(f.copies))
	}
	for i, copyRow := range f.copies {
		committed := loadCopy(t, f.runtime, copyRow.ID)
		if committed.CommitPosition == nil || *committed.CommitPosition != i {
			t.Fatalf("copy %d has wrong commit position, want %d", copyRow.ID, i)
		}
		if committed.Status != model.StorageCopyStatusCommitted || committed.PieceID == nil || committed.PieceID.String() != fmt.Sprint(100+i) {
			t.Fatalf("member %d piece = %v, want %d", i, committed.PieceID, 100+i)
		}
		content, err := f.runtime.repos.Contents.GetByID(t.Context(), copyRow.ContentID)
		if err != nil || content == nil || content.AcceptedAt == nil {
			t.Fatalf("member %d content = %#v, %v, want accepted", i, content, err)
		}
		if content.PieceCID == nil || *content.PieceCID != sends[0][i].String() {
			t.Fatalf("member %d CID does not match submitted piece %s", i, sends[0][i])
		}
	}
	if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusConfirmed || request.ConfirmedTxHash == nil {
		t.Fatalf("request = %#v", request)
	}
}

func TestRefusedCommitRequestBacksOffAndSendsTheSameRequest(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0, func(options *handlerRuntimeOptions) {
		options.testBackoff = &taskengine.BackoffPolicy{InitialDelay: time.Minute, Multiplier: 2, MaximumDelay: time.Minute}
	})
	f.provider.script = []sendOutcome{sendRefuse}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	waiting := awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		request := f.request(t, requestID)
		return task.Status == model.TaskStatusPending && task.RetryCount == 1 && request.Refusals == 1 && request.RetryAt != nil
	})
	if waiting.ResumeMode != model.TaskResumeModeExecute {
		t.Fatalf("refused task = %#v, want an execute wait", waiting)
	}
	if waiting.WaitReason != nil || !f.request(t, requestID).RetryAt.Equal(waiting.AvailableAt) {
		t.Fatalf("refusal schedule differs from task policy: task=%#v request=%#v", waiting, f.request(t, requestID))
	}
	if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusReady || request.Refusals != 1 || request.RetryAt == nil || !request.RetryAt.After(time.Now()) {
		t.Fatalf("refused request = %#v", request)
	}
	wakeTask(t, f.runtime, taskID)
	protocolWait := awaitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.ClaimGeneration > waiting.ClaimGeneration
	})
	if protocolWait.RetryCount != 1 {
		t.Fatalf("protocol wait consumed another retry: %#v", protocolWait)
	}
	if sends, _ := f.provider.sent(); len(sends) != 1 {
		t.Fatalf("provider refusal deadline was bypassed: %d submissions", len(sends))
	}
	f.retryRefusedNow(t, requestID, taskID)
	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	if sends, extras := f.provider.sent(); len(sends) != 2 || len(sends[0]) != 2 || !sameSends(sends, extras) {
		t.Fatalf("submissions = %v, want the same two-piece request twice", sends)
	}
}

func TestDroppedMemberIsTransferredAgainBeforeTheRequestIsResent(t *testing.T) {
	parked := &droppedPieces{missing: map[string]bool{}}
	f := newRegistrationFixture(t, 2, parked, 0)
	f.provider.script = []sendOutcome{sendRefuse}
	parked.drop(f.pieceCID(t, f.copies[0]))
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitTransition(t, f.runtime, taskID, func(*model.Task) bool {
		request := f.request(t, requestID)
		return request.Status == storagecommit.RequestStatusReady && request.Refusals == 1
	})
	// The member keeps its place in the signed request while its piece is
	// transferred again; the other member waits with it.
	dropped := loadCopy(t, f.runtime, f.copies[0].ID)
	if dropped.ActiveTaskID == nil || dropped.Status != model.StorageCopyStatusPending || dropped.CommitRequestID == nil || *dropped.CommitRequestID != requestID ||
		dropped.CommitPosition == nil || *dropped.CommitPosition != 0 {
		t.Fatalf("dropped member = %#v, want pending at its position", dropped)
	}
	transfer, err := f.runtime.repos.Tasks.GetByID(t.Context(), *dropped.ActiveTaskID)
	if err != nil || transfer.Type != model.TaskTypeStorageTransferPlan {
		t.Fatalf("dropped member task = %#v, %v, want a transfer plan", transfer, err)
	}
	if kept := loadCopy(t, f.runtime, f.copies[1].ID); kept.Status != model.StorageCopyStatusCommitting {
		t.Fatalf("other member = %#v, want still registering", kept)
	}

	// Once the piece is back, the whole request is sent again unchanged.
	parked.restore(f.pieceCID(t, f.copies[0]))
	f.finishTransfer(t, f.copies[0])
	f.retryRefusedNow(t, requestID, taskID)
	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if sends, extras := f.provider.sent(); len(sends) != 2 || len(sends[0]) != 2 || !sameSends(sends, extras) {
		t.Fatalf("submissions = %v, want the same two-piece request twice", sends)
	}
}

func TestCommitBlockedMemberIsolationPreservesSubmissionEvidence(t *testing.T) {
	for _, scenario := range []string{"refused", "unknown", "conflict", "proof unavailable", "status and proof unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			parked := &droppedPieces{missing: map[string]bool{}}
			f := newRegistrationFixture(t, 2, parked, 0)
			f.provider.script = []sendOutcome{sendRefuse}
			switch scenario {
			case "status and proof unavailable", "unknown":
				f.provider.script = []sendOutcome{sendLost, sendRefuse}
			default:
				parked.drop(f.pieceCID(t, f.copies[0]))
			}
			requestID, taskID := f.collect(t)
			parent, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
			if err != nil {
				t.Fatal(err)
			}
			parent = runOneStorageTask(t, f.runtime, parent, model.TaskStatusPending)
			if scenario == "unknown" || scenario == "status and proof unavailable" {
				parked.drop(f.pieceCID(t, f.copies[0]))
				f.makeResendDue(t, requestID)
				for range 2 {
					if _, err := f.runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(-time.Second)).Where("id = ?", taskID).Exec(t.Context()); err != nil {
						t.Fatal(err)
					}
					parent = runOneStorageTask(t, f.runtime, parent, model.TaskStatusPending)
				}
			}
			bad, err := f.runtime.repos.Contents.GetUploadCopyByID(t.Context(), f.copies[0].ID)
			if err != nil || bad.ActiveTaskID == nil {
				t.Fatalf("stalled member=%#v err=%v", bad, err)
			}
			owner := *bad.ActiveTaskID
			checkpoint := []byte(`{"unresolved_effect":"preserved"}`)
			if _, err := f.runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).Set("failure_reason = ?", "invalid_checkpoint").Set("checkpoint_json = ?", json.RawMessage(checkpoint)).Set("finished_at = ?", time.Now()).Where("id = ?", owner).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			sends, extras := f.provider.sent()
			switch scenario {
			case "conflict":
				f.provider.nonces.ConsumeRequest(extras[0], sdktypes.NewBigInt(9999), 1, len(sends[0]))
			case "status and proof unavailable":
				if err := f.runtime.repos.Contents.RecordCommitSubmission(t.Context(), repository.CommitSubmissionInput{
					CommitSendInput: repository.CommitSendInput{RequestID: requestID, TaskID: taskID, Sends: f.request(t, requestID).Sends},
					TxHash:          "0xpending", StatusURL: "https://provider.example/status/0xpending",
				}); err != nil {
					t.Fatal(err)
				}
				f.provider.statusDown = true
				f.provider.nonces.Err = errors.New("chain unavailable eid=rpc-failure")
			case "proof unavailable":
				f.provider.nonces.Err = errors.New("chain unavailable")
			}
			before := f.request(t, requestID)
			if _, err := f.runtime.db.NewUpdate().Model((*model.Task)(nil)).Set("available_at = ?", time.Now().Add(-time.Second)).Where("id = ?", taskID).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := model.TaskStatusFailed
			switch scenario {
			case "refused":
				want = model.TaskStatusCompleted
			case "proof unavailable":
				want = model.TaskStatusPending
			}
			settled := runOneStorageTask(t, f.runtime, parent, want)
			if scenario == "status and proof unavailable" && (settled.LastError == nil || !strings.Contains(*settled.LastError, "503") || !strings.Contains(*settled.LastError, "eid=rpc-failure")) {
				t.Fatalf("member recovery dropped query failures: %#v", settled)
			}
			bad, err = f.runtime.repos.Contents.GetUploadCopyByID(t.Context(), bad.ID)
			if err != nil || bad.ActiveTaskID == nil || *bad.ActiveTaskID != owner {
				t.Fatalf("blocked member lost its protected owner: %#v %v", bad, err)
			}
			source, err := f.runtime.repos.Tasks.GetByID(t.Context(), owner)
			if err != nil || !testutil.JSONEqual(source.Checkpoint, checkpoint) || source.SupersededAt != nil {
				t.Fatalf("blocked member lost its evidence: %#v %v", source, err)
			}
			after := f.request(t, requestID)
			if after.ExtraDataHex == nil || *after.ExtraDataHex != *before.ExtraDataHex || after.Sends != before.Sends {
				t.Fatalf("signed submission evidence changed: before=%#v after=%#v", before, after)
			}
			good, err := f.runtime.repos.Contents.GetUploadCopyByID(t.Context(), f.copies[1].ID)
			if err != nil || good.CommitRequestID == nil {
				t.Fatalf("healthy member=%#v err=%v", good, err)
			}
			if scenario == "refused" {
				if after.Status != storagecommit.RequestStatusAbandoned || after.TaskID != nil || bad.CommitRequestID != nil || *good.CommitRequestID == requestID {
					t.Fatalf("refused batch was not isolated: request=%#v bad=%#v good=%#v", after, bad, good)
				}
				cancel, done := runHandlerEngine(t, f.runtime)
				defer stopHandlerEngine(t, cancel, done)
				awaitCopiesCommitted(t, f.runtime, []*model.StorageCopy{good})
				finalSends, _ := f.provider.sent()
				if len(finalSends) != 2 || len(finalSends[1]) != 1 || finalSends[1][0].String() != f.pieceCID(t, good) {
					t.Fatalf("healthy member was not registered alone: %v", finalSends)
				}
			} else if after.Status != before.Status || after.TaskID == nil || *after.TaskID != taskID || bad.CommitRequestID == nil || *bad.CommitRequestID != requestID || *good.CommitRequestID != requestID {
				t.Fatalf("unresolved batch lost its membership: request=%#v bad=%#v good=%#v", after, bad, good)
			}
		})
	}
}

func TestSignedCommitAfterPullPaymentTermination(t *testing.T) {
	for _, phase := range []storagecommit.RequestStatus{storagecommit.RequestStatusReady, storagecommit.RequestStatusSubmitted} {
		for _, outcome := range []string{"abandoned", "confirmed", "writable", "conflict", "completed pull"} {
			t.Run(string(phase)+"/"+outcome, func(t *testing.T) {
				ctx := t.Context()
				nonces := &testutil.MockCommitNonces{}
				runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
					commitNonces: nonces, policy: cache.EvictionPolicyNone,
					parkedPieces: parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
						return synapse.ParkedPieceProcessing, nil
					}),
				})
				member, target, original := seedSealedReplacementBatch(t, runtime, 2, phase)
				runtime.storage.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
					return target, nil
				}
				blocked := &storage.DataSetPDPPaymentTerminatedError{DataSetID: *target.DataSetIDValue, PDPEndEpoch: 123}
				target.SubmitCommitFunc = func(context.Context, storage.CommitRequest) (*storage.CommitSubmission, error) {
					t.Error("submitted a batch with a blocked transfer")
					return nil, blocked
				}
				pull := bindCopyTask(t, runtime, member, model.TaskTypeStoragePull)
				if outcome == "confirmed" || outcome == "completed pull" {
					target.SubmitPullFunc = func(_ context.Context, request storage.PullRequest) (*storage.PullResult, error) {
						if outcome == "completed pull" {
							return pullStatusResult(request, storage.PullStatusComplete), nil
						}
						return pullStatusResult(request, storage.PullStatusPending), nil
					}
					pull = runOneStorageTask(t, runtime, pull, model.TaskStatusPending)
					wakeTask(t, runtime, pull.ID)
				}
				target.CheckWritableFunc = func(context.Context) error { return blocked }
				target.SubmitPullFunc = func(context.Context, storage.PullRequest) (*storage.PullResult, error) {
					if outcome == "completed pull" {
						t.Error("resubmitted completed pull after payment termination")
					}
					return nil, blocked
				}
				failed := runOneStorageTask(t, runtime, pull, model.TaskStatusFailed)
				if failed.FailureReason == nil || *failed.FailureReason != storagepull.FailurePaymentTerminated {
					t.Fatalf("pull failure = %s", describeTask(failed))
				}
				stalled := loadCopy(t, runtime, member.ID)
				if stalled.ActiveTaskID != nil || !stalled.CommitPinned() || stalled.CommitRequestID == nil ||
					*stalled.CommitRequestID != original.RequestID || *stalled.CommitPosition != *member.CommitPosition {
					t.Fatalf("unexpected transfer ownership: %#v", stalled)
				}
				attempt, err := runtime.repos.Contents.GetLastAbandonedPullAttempt(ctx, member.ContentID, member.StorageDataSetID)
				if err != nil || attempt == nil {
					t.Fatalf("missing abandoned pull: %v", err)
				}
				commit, err := runtime.repos.Tasks.GetByID(ctx, *original.TaskID)
				if err != nil {
					t.Fatal(err)
				}
				wantStatus, wantPhase := model.TaskStatusCompleted, storagecommit.RequestStatusAbandoned
				wantReason := "commit_member_recovery_blocked"
				extra, err := hex.DecodeString(*original.ExtraDataHex)
				if err != nil {
					t.Fatal(err)
				}
				switch outcome {
				case "confirmed":
					if phase == storagecommit.RequestStatusSubmitted {
						record := repository.CommitSubmissionInput{
							CommitSendInput: repository.CommitSendInput{RequestID: original.RequestID, TaskID: commit.ID, Sends: original.Sends},
							TxHash:          "0x123", StatusURL: "https://provider.example/status/0x123",
						}
						if err := runtime.repos.Contents.RecordCommitSubmission(ctx, record); err != nil {
							t.Fatal(err)
						}
						ref, _ := target.DataSetRef()
						target.GetCommitStatusFunc = func(context.Context, string) (*storage.CommitStatus, error) {
							return &storage.CommitStatus{DataSet: &ref, Kind: storage.CommitKindAddPieces, TransactionID: record.TxHash, State: storage.CommitStatePending}, nil
						}
						wakeTask(t, runtime, commit.ID)
						commit = runOneStorageTask(t, runtime, commit, model.TaskStatusPending)
						if commit.RetryCount != 0 || commit.WaitReason == nil || *commit.WaitReason != "provider_confirmation" {
							t.Fatalf("stopped observing pending receipt: %s", describeTask(commit))
						}
						target.GetCommitStatusFunc = func(context.Context, string) (*storage.CommitStatus, error) {
							return nil, errors.New("provider unavailable")
						}
					}
					nonces.ConsumeRequest(extra, *target.DataSetIDValue, 42, original.PieceCount)
					wantPhase = storagecommit.RequestStatusConfirmed
				case "conflict":
					nonces.ConsumeRequest(extra, sdktypes.NewBigInt(9999), 42, original.PieceCount)
					wantStatus, wantPhase = model.TaskStatusFailed, phase
					if phase == storagecommit.RequestStatusSubmitted {
						wantReason = string(storagecommit.AttentionSubmissionMismatch)
					}
				case "writable":
					target.CheckWritableFunc = nil
					wantStatus, wantPhase = model.TaskStatusFailed, phase
				}
				wakeTask(t, runtime, commit.ID)
				settled := runOneStorageTask(t, runtime, commit, wantStatus)
				if wantStatus == model.TaskStatusFailed && (settled.FailureReason == nil || *settled.FailureReason != wantReason) {
					t.Fatalf("expected manual recovery: %s", describeTask(settled))
				}
				current, err := runtime.repos.Contents.GetCommitRequest(ctx, original.RequestID)
				if err != nil || current.Status != wantPhase || current.Sends != original.Sends || *current.ExtraDataHex != *original.ExtraDataHex {
					t.Fatalf("batch after payment termination = %#v, %v", current, err)
				}
				if outcome == "confirmed" {
					confirmed := loadCopy(t, runtime, member.ID)
					if confirmed.Status != model.StorageCopyStatusCommitted || confirmed.PieceID == nil || confirmed.PieceID.String() != "42" || confirmed.ActiveTaskID != nil {
						t.Fatalf("late confirmation did not settle the released member: %#v", confirmed)
					}
				}
				if next, err := runtime.repos.Tasks.GetDirectSuccessor(ctx, pull.ID); err != nil || next != nil {
					t.Fatalf("automatic pull recovery = %#v, %v", next, err)
				}
			})
		}
	}
}

func TestSubmittedRequestWaitsForADroppedMemberBeforeSendingAgain(t *testing.T) {
	parked := &droppedPieces{missing: map[string]bool{}}
	f := newRegistrationFixture(t, 2, parked, 0)
	f.provider.script = []sendOutcome{sendLost, sendRefuse}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(*model.Task) bool {
		return f.request(t, requestID).Status == storagecommit.RequestStatusSubmitted
	})
	// The resend is refused because the provider dropped a piece; the member
	// is transferred again under the same request.
	parked.drop(f.pieceCID(t, f.copies[0]))
	f.makeResendDue(t, requestID)
	awaitCommitTransition(t, f.runtime, taskID, func(*model.Task) bool {
		current, err := f.runtime.repos.Contents.GetUploadCopyByID(t.Context(), f.copies[0].ID)
		return err == nil && current.Status == model.StorageCopyStatusPending
	})

	// Due again, the request still waits for that member.
	f.makeResendDue(t, requestID)
	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.WaitReason != nil && *task.WaitReason == "commit_members"
	})
	if sends, _ := f.provider.sent(); len(sends) != 2 {
		t.Fatalf("submissions while a member is transferred = %d, want 2", len(sends))
	}

	parked.restore(f.pieceCID(t, f.copies[0]))
	f.finishTransfer(t, f.copies[0])
	f.makeResendDue(t, requestID)
	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if sends, extras := f.provider.sent(); len(sends) != 3 || len(sends[0]) != 2 || !sameSends(sends, extras) {
		t.Fatalf("submissions = %v, want the same two-piece request three times", sends)
	}
}

func TestLostSendIsResentUnchangedOnceItsDelayPasses(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.script = []sendOutcome{sendLost}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	waiting := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return f.request(t, requestID).Status == storagecommit.RequestStatusSubmitted &&
			task.Status == model.TaskStatusPending && task.ResumeMode == model.TaskResumeModeRecover
	})
	var checkpoint struct {
		storagepipeline.ExecutionIdentity
		RequestID    string    `json:"request_id"`
		Sends        int       `json:"sends"`
		SentAt       time.Time `json:"sent_at"`
		NextResendAt time.Time `json:"next_resend_at"`
	}
	request := f.request(t, requestID)
	if err := json.Unmarshal(waiting.Checkpoint, &checkpoint); err != nil || request.LastSentAt == nil ||
		checkpoint.RequestID != requestID || checkpoint.Sends != request.Sends ||
		!checkpoint.SentAt.Equal(*request.LastSentAt) || !checkpoint.NextResendAt.Equal(request.LastSentAt.Add(5*time.Minute)) {
		t.Fatalf("send deadline = %#v, request=%#v, err=%v", checkpoint, request, err)
	}
	wantDeadline := checkpoint.NextResendAt
	checkpoint.RequestID = "another-request"
	checkpoint.NextResendAt = time.Now().Add(-time.Hour)
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = ? WHERE id = ?`, json.RawMessage(raw), taskID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	staleClaim := waiting.ClaimGeneration
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET available_at = ? WHERE id = ? AND status = 'pending'`, time.Now().Add(-time.Second), taskID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	corrected := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		var current struct {
			RequestID string `json:"request_id"`
		}
		return task.Status == model.TaskStatusPending && task.ClaimGeneration > staleClaim &&
			json.Unmarshal(task.Checkpoint, &current) == nil && current.RequestID == requestID
	})
	if err := json.Unmarshal(corrected.Checkpoint, &checkpoint); err != nil || !checkpoint.NextResendAt.Equal(wantDeadline) {
		t.Fatalf("corrected deadline = %#v, err=%v", checkpoint, err)
	}
	// Recovery reads the chain on every wake but sends nothing before the
	// resend delay.
	for range 10 {
		seen := f.runtime.settled.Count(taskID)
		wakeCommitTasks(t, f.runtime)
		f.runtime.settled.AwaitSettlements(t, taskID, seen+1)
	}
	if sends, _ := f.provider.sent(); len(sends) != 1 {
		t.Fatalf("submissions before the resend delay = %d, want 1", len(sends))
	}
	recovered, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(recovered.Checkpoint, &checkpoint); err != nil || checkpoint.RequestID != requestID || !checkpoint.NextResendAt.Equal(wantDeadline) {
		t.Fatalf("recovery deadline = %#v, err=%v", checkpoint, err)
	}
	f.makeResendDue(t, requestID)
	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if sends, extras := f.provider.sent(); len(sends) != 2 || !sameSends(sends, extras) {
		t.Fatalf("submissions = %v, want the same request twice", sends)
	}
}

func TestLostSendThatLandedIsConfirmedWithoutSendingAgain(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.script = []sendOutcome{sendLandedLost}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if sends, _ := f.provider.sent(); len(sends) != 1 {
		t.Fatalf("submissions = %d, want 1", len(sends))
	}
	// The chain proved the pieces, but no reply named the transaction that
	// carried them.
	if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusConfirmed || request.ConfirmedTxHash != nil {
		t.Fatalf("request = %#v, want confirmed by its nonce", request)
	}
}

func TestCommitUsesChainPieceIDsWhenReceiptDisagrees(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.script = []sendOutcome{sendAcceptUnlanded}
	requestID, taskID := f.collect(t)
	row, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
	original := f.request(t, requestID)
	if original.TxHash == nil || original.StatusURL == nil {
		t.Fatal("missing submission receipt")
	}

	// The receipt names 100 and 101, but the nonce proves 50 and 51.
	sends, extras := f.provider.sent()
	f.provider.nonces.ConsumeRequest(extras[0], f.provider.dataSet, 50, len(sends[0]))
	wakeTask(t, f.runtime, taskID)
	runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
	got := f.request(t, requestID)
	if got.Status != storagecommit.RequestStatusConfirmed || got.FirstPieceID == nil || got.FirstPieceID.String() != "50" ||
		got.TxHash == nil || *got.TxHash != *original.TxHash || got.StatusURL == nil || *got.StatusURL != *original.StatusURL ||
		got.ConfirmedTxHash != nil || got.Sends != 1 {
		t.Fatalf("want confirmation by nonce with original submission: %+v", got)
	}
	for i, member := range f.copies {
		copyRow := loadCopy(t, f.runtime, member.ID)
		if copyRow.Status != model.StorageCopyStatusCommitted || copyRow.PieceID == nil || copyRow.PieceID.String() != fmt.Sprint(50+i) {
			t.Fatalf("member %d: got %s, piece %v", i, copyRow.Status, copyRow.PieceID)
		}
	}
}

func TestCommitRecoveryKeepsReceiptOnMalformedStatus(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"txHash":`))
	}))
	defer server.Close()
	f.provider.target.ServiceURLValue = server.URL
	f.provider.script = []sendOutcome{sendAcceptUnlanded}
	requestID, taskID := f.collect(t)
	row, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
	original := f.request(t, requestID)
	if original.TxHash == nil || original.StatusURL == nil {
		t.Fatal("missing original submission receipt")
	}

	// The first resend deadline has passed, but the request has not reached
	// the attention threshold. Restore the checkpoint in its v0.8.0 format.
	sentAt := time.Now().UTC().Add(-6 * time.Minute).Truncate(time.Microsecond)
	checkpoint := fmt.Sprintf(`{%s, "request_id":%q, "transaction_id":%q,
		"sends":1, "sent_at":%q, "next_resend_at":%q}`, synapseV080Identity, requestID,
		*original.TxHash, sentAt.Format(time.RFC3339Nano), sentAt.Add(5*time.Minute).Format(time.RFC3339Nano))
	if _, err := f.runtime.db.NewRaw(`UPDATE storage_commit_requests SET first_sent_at = ?, submitted_at = ?, last_sent_at = ? WHERE request_id = ?`,
		sentAt, sentAt, sentAt, requestID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = ? WHERE id = ?`, json.RawMessage(checkpoint), taskID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}

	client, err := pdp.New(server.URL, pdp.WithHTTPClient(server.Client()), pdp.WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	status := f.provider.target.GetCommitStatusFunc
	polls := 0
	f.provider.target.GetCommitStatusFunc = func(ctx context.Context, url string) (*storage.CommitStatus, error) {
		polls++
		if url != *original.StatusURL {
			t.Errorf("status URL = %q, want %q", url, *original.StatusURL)
		}
		_, err := client.GetAddPiecesStatus(ctx, url)
		if !errors.Is(err, pdp.ErrInvalidStatus) {
			t.Errorf("expected malformed SDK status, got %v", err)
		}
		return nil, err
	}
	for i, chainErr := range []error{nil, errors.New("RPC unavailable")} {
		f.provider.nonces.Err = chainErr
		wakeTask(t, f.runtime, taskID)
		row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
		if polls != i+1 {
			t.Fatalf("status queries = %d, want %d", polls, i+1)
		}
		request := f.request(t, requestID)
		if request.TxHash == nil || *request.TxHash != *original.TxHash || request.StatusURL == nil || *request.StatusURL != *original.StatusURL ||
			request.Sends != 1 || request.AttentionAt != nil || row.ResumeMode != model.TaskResumeModeRecover || row.RetryCount != 0 {
			t.Fatalf("malformed status with chain error %v changed submission evidence or retry policy: %#v, %s", chainErr, request, describeTask(row))
		}
	}

	f.provider.nonces.Err = nil
	f.provider.target.GetCommitStatusFunc = status
	sends, extras := f.provider.sent()
	f.provider.nonces.ConsumeRequest(extras[0], f.provider.dataSet, 100, len(sends[0]))
	wakeTask(t, f.runtime, taskID)
	runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
	request := f.request(t, requestID)
	if request.Sends != 1 || request.ConfirmedTxHash == nil || *request.ConfirmedTxHash != *original.TxHash {
		t.Fatalf("want confirmation of the original transaction without a resend: %#v", request)
	}
}

func TestUnanswerableSubmissionIsSentAgainOnceFlagged(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.script = []sendOutcome{sendAcceptUnlanded}
	f.provider.statusDown = true
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer func() { stopHandlerEngine(t, cancel, done) }()

	observed := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool {
		return task.Status == model.TaskStatusPending && task.ResumeMode == model.TaskResumeModeRecover &&
			f.request(t, requestID).TxHash != nil && task.LastError != nil
	})
	if observed.RetryCount != 0 || !strings.Contains(*observed.LastError, "unavailable") {
		t.Fatalf("provider observation consumed retry or lost details: %#v", observed)
	}
	// Rewriting fixture history must not race with settlement of the same rows.
	stopHandlerEngine(t, cancel, done)
	// The provider accepted the request but its transaction never landed, and
	// its status endpoint stays down past the attention threshold.
	legacyStart := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
	if err := f.runtime.db.RunInTx(t.Context(), nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.NewRaw(`UPDATE storage_commit_requests SET first_sent_at = ?, submitted_at = ?, last_sent_at = ? WHERE request_id = ?`,
			legacyStart, time.Now().Add(-time.Hour), time.Now().Add(-time.Hour), requestID).Exec(ctx); err != nil {
			return err
		}
		_, err := tx.NewRaw(`UPDATE tasks SET work_started_at = NULL WHERE id = ?`, taskID).Exec(ctx)
		return err
	}); err != nil {
		t.Fatalf("age submission: %v", err)
	}
	cancel, done = runHandlerEngine(t, f.runtime)
	completed := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	if completed.LastError != nil {
		t.Fatalf("successful confirmation retained observation failure: %s", *completed.LastError)
	}
	if completed.WorkStartedAt == nil || !completed.WorkStartedAt.After(legacyStart) {
		t.Fatalf("registration recovery start = %v, must be after the original submission %v", completed.WorkStartedAt, legacyStart)
	}
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if sends, extras := f.provider.sent(); len(sends) != 2 || !sameSends(sends, extras) {
		t.Fatalf("submissions = %v, want the same request sent again", sends)
	}
}

func TestReadyRequestWhoseNonceWasSpentIsSignedAgain(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.spendFirstNonce = true
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusAbandoned {
		t.Fatalf("first request = %#v, want given up", request)
	}
	sends, extras := f.provider.sent()
	if len(sends) != 1 || len(sends[0]) != 2 {
		t.Fatalf("submissions = %v, want one under the new signature", sends)
	}
	nonce, err := storagecommit.ExtraDataNonce(extras[0])
	if err != nil || nonce.String() != "42" {
		t.Fatalf("sent nonce = %v, %v, want the second signature", nonce, err)
	}
	for _, copyRow := range f.copies {
		committed := loadCopy(t, f.runtime, copyRow.ID)
		if committed.CommitRequestID == nil || *committed.CommitRequestID == requestID {
			t.Fatalf("member %d request = %v, want the new request", copyRow.ID, committed.CommitRequestID)
		}
	}
}

func TestSubmittedRequestWhoseNonceWasSpentStopsForReview(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.script = []sendOutcome{sendSpentElsewhere}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	failed := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusFailed })
	if failed.FailureReason == nil || *failed.FailureReason != string(storagecommit.AttentionSubmissionMismatch) || !handlerTaskRetryable(t, f.runtime, failed) {
		t.Fatalf("stopped task = %#v, want a retryable submission_mismatch", failed)
	}
	request := f.request(t, requestID)
	if request.Status != storagecommit.RequestStatusSubmitted || request.AttentionCode == nil ||
		*request.AttentionCode != string(storagecommit.AttentionSubmissionMismatch) {
		t.Fatalf("request = %#v, want flagged submission_mismatch", request)
	}
	if err := f.runtime.repos.Tasks.AcknowledgeFailed(t.Context(), taskID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("dismissing the stopped registration = %v, want conflict", err)
	}
	if sends, _ := f.provider.sent(); len(sends) != 1 {
		t.Fatalf("submissions = %d, want 1", len(sends))
	}
}

func TestRequestForADataSetThatRefusesWritesIsGivenUp(t *testing.T) {
	f := newRegistrationFixture(t, 2, nil, 0)
	f.provider.target.CheckWritableFunc = func(context.Context) error { return storage.ErrDataSetUnavailable }
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	if request := f.request(t, requestID); request.Status != storagecommit.RequestStatusAbandoned {
		t.Fatalf("request = %#v, want given up", request)
	}
	for _, copyRow := range f.copies {
		if failed := loadCopy(t, f.runtime, copyRow.ID); failed.Status != model.StorageCopyStatusFailed || failed.CommitRequestID != nil {
			t.Fatalf("member = %#v, want failed outside the request", failed)
		}
	}
	if sends, _ := f.provider.sent(); len(sends) != 0 {
		t.Fatalf("submissions = %d, want none", len(sends))
	}
}

func TestUnknownAttentionCodeStopsRecovery(t *testing.T) {
	f := newRegistrationFixture(t, 1, nil, 0)
	f.provider.script = []sendOutcome{sendLost}
	requestID, taskID := f.collect(t)
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(*model.Task) bool {
		return f.request(t, requestID).Status == storagecommit.RequestStatusSubmitted
	})
	// A later version flagged the request with a code this one does not know.
	if _, err := f.runtime.db.NewRaw(`UPDATE storage_commit_requests SET attention_code = 'future_review', attention_at = ? WHERE request_id = ?`,
		time.Now(), requestID).Exec(t.Context()); err != nil {
		t.Fatalf("flag request: %v", err)
	}
	f.makeResendDue(t, requestID)
	failed := awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusFailed })
	if failed.FailureReason == nil || *failed.FailureReason != "commit_attention_unknown" || handlerTaskRetryable(t, f.runtime, failed) {
		t.Fatalf("stopped task = %#v, reason=%v retryable=%v, want a non-retryable unknown attention stop", failed, failed.FailureReason, handlerTaskRetryable(t, f.runtime, failed))
	}
	if sends, _ := f.provider.sent(); len(sends) != 1 {
		t.Fatalf("submissions = %d, want only the lost one", len(sends))
	}
}

func TestRequestTooLargeToSignIsSplitInHalves(t *testing.T) {
	f := newRegistrationFixture(t, 4, nil, 30*time.Minute)
	f.provider.maxSigned = 2
	requestID, taskID := f.collect(t)
	if _, err := f.runtime.repos.Contents.RequestCommitSeal(t.Context(), requestID); err != nil {
		t.Fatal(err)
	}
	cancel, done := runHandlerEngine(t, f.runtime)
	defer stopHandlerEngine(t, cancel, done)

	awaitCommitTransition(t, f.runtime, taskID, func(task *model.Task) bool { return task.Status == model.TaskStatusCompleted })
	spilled, err := f.runtime.repos.Contents.ListCommitBatches(t.Context(), repository.CommitBatchFilter{Status: storagecommit.RequestStatusCollecting, Limit: 20})
	if err != nil || len(spilled) != 1 || spilled[0].SealRequestedAt != nil {
		t.Fatalf("spilled requests = %#v, %v", spilled, err)
	}
	if _, err := f.runtime.repos.Contents.RequestCommitSeal(t.Context(), spilled[0].RequestID); err != nil {
		t.Fatal(err)
	}
	awaitCopiesCommitted(t, f.runtime, f.copies)
	if request := f.request(t, requestID); request.PieceCount != 2 || request.Status != storagecommit.RequestStatusConfirmed {
		t.Fatalf("first request = %#v, want the half that fits", request)
	}
	if sends, _ := f.provider.sent(); len(sends) != 2 || len(sends[0]) != 2 || len(sends[1]) != 2 {
		t.Fatalf("submissions = %v, want two requests of two pieces", sends)
	}
}

// Exhaustion retains the sealed request even when the last send was refused or its outcome is unknown.
func TestCommitExhaustionRetainsEvidenceWithoutReopeningMembers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		outcome   sendOutcome
		status    storagecommit.RequestStatus
		wantSends int
	}{
		{"refused", sendRefuse, storagecommit.RequestStatusReady, 0},
		{"unknown outcome", sendLost, storagecommit.RequestStatusSubmitted, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parked := &droppedPieces{missing: map[string]bool{}}
			f := newRegistrationFixture(t, 1, parked, 0, func(options *handlerRuntimeOptions) {
				options.maxAttempts = new(1)
			})
			f.provider.script = []sendOutcome{tc.outcome}
			parked.drop(f.pieceCID(t, f.copies[0]))
			requestID, taskID := f.collect(t)
			cancel, done := runHandlerEngine(t, f.runtime)
			defer stopHandlerEngine(t, cancel, done)
			failed := awaitCommitTransition(t, f.runtime, taskID, func(row *model.Task) bool { return row.Status == model.TaskStatusFailed })
			if failed.FailureReason == nil || *failed.FailureReason != "attempts_exhausted" || failed.RetryCount != 0 {
				t.Fatalf("exhausted coordinator = %#v", failed)
			}
			request := f.request(t, requestID)
			if request.Status != tc.status || request.TaskID == nil || *request.TaskID != taskID || request.ExtraDataHex == nil || request.SealedAt == nil || request.FirstSentAt == nil || request.LastSentAt == nil || request.Sends != tc.wantSends {
				t.Fatalf("exhaustion lost request evidence or owner: %#v", request)
			}
			member := loadCopy(t, f.runtime, f.copies[0].ID)
			if member.CommitRequestID == nil || *member.CommitRequestID != requestID || member.CommitPosition == nil || member.ActiveTaskID != nil {
				t.Fatalf("exhaustion reopened or detached member: %#v", member)
			}
			count, err := f.runtime.db.NewSelect().Model((*model.Task)(nil)).Where("type IN (?)", bun.List([]model.TaskType{model.TaskTypeStorageTransferPlan, model.TaskTypeStorageStore, model.TaskTypeStoragePull})).Count(t.Context())
			if err != nil || count != 0 {
				t.Fatalf("exhaustion created %d recovery tasks, err=%v", count, err)
			}
			if sends, _ := f.provider.sent(); len(sends) != 1 {
				t.Fatalf("submissions = %d, want one", len(sends))
			}
		})
	}
}

type droppedPieces struct {
	mu      sync.Mutex
	missing map[string]bool
}

func (d *droppedPieces) drop(pieceCID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.missing[pieceCID] = true
}

func (d *droppedPieces) restore(pieceCID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.missing, pieceCID)
}

func (d *droppedPieces) FindParkedPiece(_ context.Context, _ string, pieceCID cid.Cid) (synapse.ParkedPieceState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.missing[pieceCID.String()] {
		return synapse.ParkedPieceMissing, nil
	}
	return synapse.ParkedPieceReady, nil
}
