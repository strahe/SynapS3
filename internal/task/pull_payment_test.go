package task_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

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

type pullPaymentTarget struct {
	synapse.DataSetTarget
	writeErr error
}

func (t pullPaymentTarget) CheckWritable(context.Context) error { return t.writeErr }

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
	var writeErr error
	if end != 0 {
		writeErr = &storage.DataSetPDPPaymentTerminatedError{DataSetID: ref.DataSetID(), PDPEndEpoch: end}
	}
	runtime.storage.OpenDataSetTargetFunc = func(ctx context.Context, id sdktypes.BigInt, opts storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
		target, err := adapter.OpenDataSetTarget(ctx, id, opts)
		if err != nil {
			return nil, err
		}
		return pullPaymentTarget{target, writeErr}, nil
	}
}

func TestPullPaymentTermination(t *testing.T) {
	for _, tc := range []struct {
		name   string
		first  string
		legacy string
	}{
		{name: "first send blocked"},
		{name: "accepted", first: "pending"},
		{name: "queue full", first: "queue"},
		{name: "lost response", first: "lost"},
		{name: "retry with legacy replay flag", first: "lost", legacy: "replay"},
		{name: "retry before legacy replay deadline", first: "pending", legacy: "delayed"},
		{name: "retry without checkpoint", first: "pending", legacy: "missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var posts, queries atomic.Int32
			runtime, pipeline, row := newPullTask(t, nil, parkedPieceCheckerFunc(func(context.Context, string, cid.Cid) (synapse.ParkedPieceState, error) {
				queries.Add(1)
				return synapse.ParkedPieceReady, nil
			}), nil)
			version := addPullVersion(t, runtime, pipeline)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /pdp/piece/pull", func(w http.ResponseWriter, r *http.Request) {
				if posts.Add(1) != 1 || r.Header.Get("Authorization") != "" {
					t.Error("unexpected pull request")
				}
				switch tc.first {
				case "queue":
					w.Header().Set("Retry-After", "60")
					http.Error(w, "pull queue backpressure", http.StatusTooManyRequests)
				case "lost":
					panic(http.ErrAbortHandler)
				default:
					_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
				}
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			var wantPosts int32
			if tc.first != "" {
				bindPullPaymentTarget(t, runtime, pipeline, server, 0)
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				wantPosts = 1
				if posts.Load() != wantPosts || row.ResumeMode != model.TaskResumeModeRecover {
					t.Fatalf("initial pull: %s posts=%d", describeTask(row), posts.Load())
				}
				if tc.first == "pending" && derefTaskField(row.WaitReason) != "provider_confirmation" {
					t.Fatalf("expected accepted pull: %s", describeTask(row))
				}
				if tc.first == "queue" {
					if row.WaitReason == nil || *row.WaitReason != storagepull.WaitQueueFull {
						t.Fatalf("expected queue wait: %s", describeTask(row))
					}
					expirePullQueueDeadline(t, runtime, row)
				}
				wakeTask(t, runtime, row.ID)
			}
			bindPullPaymentTarget(t, runtime, pipeline, server, 123)
			if tc.legacy != "" {
				settleHandlerTaskFixture(t, runtime, row.ID, model.TaskStatusFailed, new(storagepull.FailurePaymentTerminated))
				update := runtime.db.NewUpdate().Model((*model.Task)(nil)).Where("id = ?", row.ID)
				switch tc.legacy {
				case "missing":
					update = update.Set("checkpoint_json = NULL")
				case "replay":
					update = update.Set(`checkpoint_json = checkpoint_json || '{"replay_on_block":true}'::jsonb`)
				case "delayed":
					update = update.Set(`checkpoint_json = checkpoint_json || jsonb_build_object('next_request_at', now() + interval '1 hour')`)
				}
				if _, err := update.Exec(ctx); err != nil {
					t.Fatal(err)
				}
				next, err := runtime.service.Retry(ctx, row.ID)
				if err != nil || next == nil || next.ResumeMode != model.TaskResumeModeRecover || next.Type != model.TaskTypeStoragePull {
					t.Fatalf("legacy retry = %+v, %v", next, err)
				}
				row = next
			}
			failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
			if failed.FailureReason == nil || *failed.FailureReason != storagepull.FailurePaymentTerminated ||
				failed.RetryCount != row.RetryCount || posts.Load() != wantPosts || queries.Load() != 0 {
				t.Fatalf("pull termination: %s posts=%d queries=%d", describeTask(failed), posts.Load(), queries.Load())
			}
			var attempt storagepull.Attempt
			if err := runtime.db.NewSelect().Model(&attempt).Where("content_id = ?", pipeline.upload.ID).Scan(ctx); err != nil {
				t.Fatal(err)
			}
			copyRow := loadCopy(t, runtime, pipeline.target.ID)
			if attempt.Status != storagepull.AttemptStatusAbandoned || attempt.ResolvedAt == nil ||
				copyRow.ActiveTaskID != nil || copyRow.CommitRequestID != nil || copyRow.Status != model.StorageCopyStatusFailed {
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

func TestPullPaymentTerminationBeforeResubmit(t *testing.T) {
	ctx := t.Context()
	var posts atomic.Int32
	runtime, pipeline, row := newPullTask(t, nil, nil, nil)
	other := addPullVersion(t, runtime, pipeline)
	version := addPullVersion(t, runtime, pipeline)
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		posts.Add(1)
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	bindPullPaymentTarget(t, runtime, pipeline, server, 0)
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	wakeTask(t, runtime, row.ID)
	row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	if row.ResumeMode != model.TaskResumeModeExecute {
		t.Fatalf("expected resubmission after missing piece: %s", describeTask(row))
	}
	bindPullPaymentTarget(t, runtime, pipeline, server, 123)
	wakeTask(t, runtime, row.ID)
	failed := runOneStorageTask(t, runtime, row, model.TaskStatusFailed)
	if derefTaskField(failed.FailureReason) != storagepull.FailurePaymentTerminated || posts.Load() != 1 {
		t.Fatalf("resubmission: %s posts=%d", describeTask(failed), posts.Load())
	}
	if attempt, err := runtime.repos.Contents.GetLastAbandonedPullAttempt(ctx, pipeline.upload.ID, pipeline.targetSet.ID); err != nil || attempt == nil {
		t.Fatalf("missing abandoned pull: %v", err)
	}
	if _, err := runtime.repos.Objects.DeleteObjectVersionPermanently(ctx, repository.DeleteObjectVersionInput{
		BucketID: version.BucketID, Key: version.Key, VersionID: version.VersionID,
	}); err != nil {
		t.Fatal(err)
	}
	remaining, err := runtime.repos.Objects.GetVersionByID(ctx, other.VersionID)
	if err != nil || remaining == nil || remaining.ContentID == nil || *remaining.ContentID != pipeline.upload.ID {
		t.Fatalf("shared version: %+v, %v", remaining, err)
	}
	sources, err := runtime.repos.Contents.ListReadableCommittedCopies(ctx, pipeline.upload.ID)
	if err != nil || len(sources) != 1 || sources[0].PieceCID != pipeline.pieceCID.String() {
		t.Fatalf("shared version sources: %+v, %v", sources, err)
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
