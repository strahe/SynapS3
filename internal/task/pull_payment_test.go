package task_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/signer"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

type pullPaymentResolver struct {
	storage.ContextResolver
	target *storage.DataSetContext
}

func (r pullPaymentResolver) ResolveDataSetContext(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (*storage.DataSetContext, error) {
	return r.target, nil
}

func bindPullPaymentTarget(t *testing.T, runtime handlerTestRuntime, pipeline seededCopyPipeline, server *httptest.Server, end sdktypes.Epoch) {
	t.Helper()
	id := testutil.DefaultContextIdentity
	ref, err := storage.NewDataSetRef(pipeline.targetSet.ProviderID.SDK(), pipeline.targetSet.DataSetID.SDK(), pipeline.targetClient)
	if err != nil {
		t.Fatal(err)
	}
	reader := replayDataSet{record: warmstorage.DataSetInfo{
		DataSetID: ref.DataSetID(), ProviderID: ref.ProviderID(), ClientDataSetID: ref.ClientDataSetID(),
		Payer: id.Payer, StorageTermsID: new(common.Hash), PDPEndEpoch: end,
	}}
	client, err := pdp.New(server.URL, pdp.WithHTTPClient(server.Client()), pdp.WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	wallet, err := signer.NewSecp256k1SignerFromBytes(common.FromHex(testutil.WalletPrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	ds, err := storage.NewDataSetContext(storage.Provider{ID: ref.ProviderID(), ServiceURL: server.URL}, client, wallet, ref,
		storage.WithPayer(id.Payer), storage.WithChainID(id.ChainID), storage.WithRecordKeeper(id.RecordKeeper),
		storage.WithFWSSDataSetReader(reader))
	if err != nil {
		t.Fatal(err)
	}
	service, err := storage.New(storage.Options{ContextResolver: pullPaymentResolver{target: ds}, PayerAddress: id.Payer, ChainID: id.ChainID, RecordKeeper: id.RecordKeeper})
	if err != nil {
		t.Fatal(err)
	}
	adapter := synapse.AdaptStorageService(service, nil, id)
	adapter.ConfigureProviderHTTPClient(true)
	runtime.storage.OpenDataSetTargetFunc = adapter.OpenDataSetTarget
}

func TestPullPaymentTermination(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lost        bool
		pending     int32
		reply       string
		replayError int
	}{
		{name: "first send blocked"},
		{name: "provider confirms failure", reply: "failed"},
		{name: "provider confirms completion after another poll", pending: 1, reply: "complete"},
		{name: "provider confirms only after manual retry", reply: "failed", replayError: http.StatusConflict},
		{name: "manual retry respects replay delay", reply: "failed", replayError: http.StatusTooManyRequests},
		{name: "manual retry respects service outage delay", reply: "failed", replayError: http.StatusServiceUnavailable},
		{name: "manual retry recovers lost response", lost: true, reply: "failed"},
		{name: "manual retry confirms pending after lost response", lost: true, pending: 1, reply: "complete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			runtime, pipeline, row := newPullTask(t, nil, nil, nil)
			version := &model.ObjectVersion{
				VersionID: model.NewVersionID(), BucketID: pipeline.upload.BucketID, Key: "pull.bin",
				ContentID: &pipeline.upload.ID, Size: pipeline.upload.ContentSize, ETag: "pull", ContentType: "application/octet-stream",
			}
			if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			var original atomic.Value
			delayed := tc.replayError == http.StatusTooManyRequests || tc.replayError == http.StatusServiceUnavailable
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/pdp/piece/pull" || r.Header.Get("Authorization") != "" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				req, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				n := calls.Add(1)
				if n == 1 {
					original.Store(req)
					if tc.lost {
						panic(http.ErrAbortHandler)
					}
					_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
					return
				}
				if !bytes.Equal(req, original.Load().([]byte)) {
					t.Error("status replay changed the accepted request")
				}
				if n <= 1+tc.pending {
					_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
					return
				}
				if tc.replayError != 0 && n == 2 {
					if delayed {
						w.Header().Set("Retry-After", "3600")
					}
					w.WriteHeader(tc.replayError)
					return
				}
				_, _ = fmt.Fprintf(w, `{"status":%q,"pieces":[{"pieceCid":%q,"status":%q}]}`, tc.reply, pipeline.pieceCID.String(), tc.reply)
			}))
			defer server.Close()
			if tc.reply != "" {
				bindPullPaymentTarget(t, runtime, pipeline, server, 0)
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				if calls.Load() != 1 || !tc.lost && (row.WaitReason == nil || *row.WaitReason != "provider_confirmation") {
					t.Fatalf("unexpected initial pull: %s", describeTask(row))
				}
				wakeTask(t, runtime, row.ID)
			}
			bindPullPaymentTarget(t, runtime, pipeline, server, 123)
			var wantCalls int32
			if tc.lost {
				wantCalls = 1
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				wakeTask(t, runtime, row.ID)
			} else if tc.reply != "" {
				wantCalls = 2 + tc.pending
				for n := int32(1); n < wantCalls; n++ {
					row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
					if calls.Load() != n || row.ResumeMode != model.TaskResumeModeExecute {
						t.Fatalf("unexpected replay in recovery: %s", describeTask(row))
					}
					wakeTask(t, runtime, row.ID)
					if n+1 == wantCalls {
						break
					}
					row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
					if calls.Load() != n+1 || row.ResumeMode != model.TaskResumeModeRecover || row.RetryCount != 0 {
						t.Fatalf("pending replay did not return to observation: %s", describeTask(row))
					}
					wakeTask(t, runtime, row.ID)
				}
			}
			failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
			if failed.FailureReason == nil || *failed.FailureReason != storagepull.FailurePaymentTerminated || failed.RetryCount != row.RetryCount || calls.Load() != wantCalls {
				t.Fatalf("pull termination = %s calls=%d", describeTask(failed), calls.Load())
			}
			var attempt storagepull.Attempt
			if err := runtime.db.NewSelect().Model(&attempt).Where("content_id = ?", pipeline.upload.ID).Scan(ctx); err != nil {
				t.Fatal(err)
			}
			copyRow := loadCopy(t, runtime, pipeline.target.ID)
			if tc.lost || tc.replayError != 0 {
				var request replayBody
				if err := json.Unmarshal(original.Load().([]byte), &request); err != nil {
					t.Fatal(err)
				}
				if attempt.ResolvedAt != nil || copyRow.ActiveTaskID == nil || *copyRow.ActiveTaskID != row.ID || "0x"+attempt.ExtraDataHex != request.ExtraData {
					t.Fatalf("lost original attempt: %#v, %#v", attempt, copyRow)
				}
				if _, err := runtime.repos.Objects.DeleteObjectVersionPermanently(ctx, repository.DeleteObjectVersionInput{
					BucketID: version.BucketID, Key: version.Key, VersionID: version.VersionID,
				}); !errors.Is(err, repository.ErrPermanentDeleteStorageBusy) {
					t.Fatalf("delete with an unresolved pull = %v", err)
				}
				manual, err := runtime.service.Retry(ctx, failed.ID)
				if err != nil {
					t.Fatal(err)
				}
				manual = runOneStorageTask(t, runtime, manual, model.TaskStatusPending)
				if delayed {
					if manual.AvailableAt.Before(time.Now().Add(59*time.Minute)) || manual.RetryCount != 0 || calls.Load() != wantCalls {
						t.Fatalf("manual retry bypassed provider delay: %s", describeTask(manual))
					}
					expirePullQueueDeadline(t, runtime, manual)
					wakeTask(t, runtime, manual.ID)
					manual = runOneStorageTask(t, runtime, manual, model.TaskStatusPending)
				}
				if manual.ResumeMode != model.TaskResumeModeExecute || calls.Load() != wantCalls {
					t.Fatalf("unexpected manual replay during recovery: %s", describeTask(manual))
				}
				if tc.lost && tc.pending > 0 {
					wakeTask(t, runtime, manual.ID)
					manual = runOneStorageTask(t, runtime, manual, model.TaskStatusPending)
					wantCalls++
					var checkpoint struct {
						Accepted      bool `json:"accepted"`
						ReplayOnBlock bool `json:"replay_on_block"`
					}
					if err := json.Unmarshal(manual.Checkpoint, &checkpoint); err != nil || !checkpoint.Accepted || checkpoint.ReplayOnBlock {
						t.Fatalf("manual replay did not record acceptance: %+v, %v", checkpoint, err)
					}
					wakeTask(t, runtime, manual.ID)
					manual = runOneStorageTask(t, runtime, manual, model.TaskStatusPending)
				}
				wakeTask(t, runtime, manual.ID)
				runOneStorageTask(t, runtime, manual, model.TaskStatusFailed)
				if calls.Load() != wantCalls+1 {
					t.Fatalf("requests after manual recovery = %d, want %d", calls.Load(), wantCalls+1)
				}
				if err := runtime.db.NewSelect().Model(&attempt).WherePK().Scan(ctx); err != nil {
					t.Fatal(err)
				}
				copyRow = loadCopy(t, runtime, pipeline.target.ID)
			}
			if attempt.ResolvedAt == nil || copyRow.ActiveTaskID != nil || copyRow.Status != model.StorageCopyStatusFailed {
				t.Fatalf("pull not settled: %#v, %#v", attempt, copyRow)
			}
			if _, err := runtime.repos.Objects.DeleteObjectVersionPermanently(ctx, repository.DeleteObjectVersionInput{
				BucketID: version.BucketID, Key: version.Key, VersionID: version.VersionID,
			}); err != nil {
				t.Fatalf("delete last version: %v", err)
			}
		})
	}
}

func TestPullPaymentTerminationAfterLostResponseKeepsAttempt(t *testing.T) {
	var calls atomic.Int32
	runtime, pipeline, row := newPullTask(t, func(context.Context, storage.PullRequest) (*storage.PullResult, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("lost response")
		}
		return nil, &storage.DataSetPDPPaymentTerminatedError{DataSetID: sdktypes.NewBigInt(202), PDPEndEpoch: 123}
	}, nil, nil)
	pending := runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	wakeTask(t, runtime, row.ID)
	pending = runOneStorageTask(t, runtime, pending, model.TaskStatusPending)
	wakeTask(t, runtime, row.ID)
	assertProtectedPullFailure(t, runtime, pipeline, pending, storagepull.FailurePaymentTerminated)
	if calls.Load() != 2 {
		t.Fatalf("pull calls = %d, want 2", calls.Load())
	}
}

func addPullVersion(t *testing.T, runtime handlerTestRuntime, pipeline seededCopyPipeline) *model.ObjectVersion {
	t.Helper()
	version := &model.ObjectVersion{
		VersionID: model.NewVersionID(), BucketID: pipeline.upload.BucketID, Key: "complete.bin",
		ContentID: &pipeline.upload.ID, Size: pipeline.upload.ContentSize, ETag: "complete", ContentType: "application/octet-stream",
	}
	if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(t.Context(), version); err != nil {
		t.Fatal(err)
	}
	return version
}

type writablePullTarget struct {
	synapse.DataSetTarget
}

func (writablePullTarget) CheckWritable(context.Context) error { return nil }

func TestCompletedPullResumesWithoutPost(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			var posts, queries atomic.Int32
			runtime, pipeline, row := newPullTask(t, nil, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
				if queries.Add(1) == 1 {
					if pending {
						return "", io.ErrUnexpectedEOF
					}
					return synapse.ParkedPieceProcessing, nil
				}
				return synapse.ParkedPieceReady, nil
			}), nil)
			addPullVersion(t, runtime, pipeline)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /pdp/piece/pull", func(w http.ResponseWriter, _ *http.Request) {
				if posts.Add(1) == 1 && pending {
					_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"status":"complete","pieces":[{"pieceCid":%q,"status":"complete"}]}`, pipeline.pieceCID.String())
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			bindPullPaymentTarget(t, runtime, pipeline, server, 0)
			open := runtime.storage.OpenDataSetTargetFunc
			runtime.storage.OpenDataSetTargetFunc = func(ctx context.Context, id sdktypes.BigInt, opts storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
				target, err := open(ctx, id, opts)
				return writablePullTarget{target}, err
			}
			want := int32(1)
			if pending {
				want++
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				wakeTask(t, runtime, row.ID)
			}
			row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
			if posts.Load() != want || queries.Load() != 1 {
				t.Fatalf("before recovery: posts=%d queries=%d", posts.Load(), queries.Load())
			}
			wakeTask(t, runtime, row.ID)
			runOneStorageTask(t, runtime, row, model.TaskStatusCompleted)
			copyRow := loadCopy(t, runtime, pipeline.target.ID)
			if posts.Load() != want || queries.Load() != 2 || copyRow.Status != model.StorageCopyStatusPieceReady || copyRow.CommitRequestID == nil {
				t.Fatalf("after recovery: posts=%d queries=%d status=%s commit=%v", posts.Load(), queries.Load(), copyRow.Status, copyRow.CommitRequestID)
			}
		})
	}
}
