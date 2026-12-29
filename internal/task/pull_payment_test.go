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

	"github.com/ethereum/go-ethereum/common"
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
		name     string
		accepted bool
		pending  int32
		reply    string
		keep     bool
	}{
		{name: "first send blocked"},
		{name: "provider confirms failure", accepted: true, reply: "failed"},
		{name: "provider confirms completion after another poll", accepted: true, pending: 1, reply: "complete"},
		{name: "provider confirms only after manual retry", accepted: true, reply: "failed", keep: true},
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
				if tc.keep && n == 2 {
					w.WriteHeader(http.StatusConflict)
					return
				}
				_, _ = fmt.Fprintf(w, `{"status":%q,"pieces":[{"pieceCid":%q,"status":%q}]}`, tc.reply, pipeline.pieceCID.String(), tc.reply)
			}))
			defer server.Close()
			if tc.accepted {
				bindPullPaymentTarget(t, runtime, pipeline, server, 0)
				row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
				if calls.Load() != 1 || row.WaitReason == nil || *row.WaitReason != "provider_confirmation" {
					t.Fatalf("pull not accepted: %s", describeTask(row))
				}
				wakeTask(t, runtime, row.ID)
			}
			bindPullPaymentTarget(t, runtime, pipeline, server, 123)
			var wantCalls int32
			if tc.accepted {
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
			if failed.FailureReason == nil || *failed.FailureReason != storagepull.FailurePaymentTerminated || failed.RetryCount != 0 || calls.Load() != wantCalls {
				t.Fatalf("pull termination = %s calls=%d", describeTask(failed), calls.Load())
			}
			var attempt storagepull.Attempt
			if err := runtime.db.NewSelect().Model(&attempt).Where("content_id = ?", pipeline.upload.ID).Scan(ctx); err != nil {
				t.Fatal(err)
			}
			copyRow := loadCopy(t, runtime, pipeline.target.ID)
			if tc.keep {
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
				wakeTask(t, runtime, manual.ID)
				runOneStorageTask(t, runtime, manual, model.TaskStatusFailed)
				if calls.Load() != 3 {
					t.Fatalf("requests after manual recovery = %d, want 3", calls.Load())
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
