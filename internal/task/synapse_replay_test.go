package task_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

type replayDataSet struct {
	storage.FWSSDataSetReader
	record warmstorage.DataSetInfo
}

func (r replayDataSet) GetDataSetWithMetadata(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, map[string]string, error) {
	return &r.record, map[string]string{}, nil
}

type replayBody struct {
	ExtraData, RecordKeeper string
	DataSetID               uint64
	Pieces                  []struct{ PieceCID, SourceURL string }
}

const (
	replayHash       = "0x1111111111111111111111111111111111111111111111111111111111111111"
	replayStatusPath = "/pdp/data-sets/6011/pieces/added/" + replayHash
)

func serveReplayRequests(t *testing.T, want replayBody) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var pulls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /pdp/piece/pull", func(w http.ResponseWriter, r *http.Request) {
		pulls.Add(1)
		var got replayBody
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("replayed pull differs from v0.8.0: %+v, %v", got, err)
		}
		_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
	})
	mux.HandleFunc("POST /pdp/data-sets/6011/pieces", func(w http.ResponseWriter, r *http.Request) {
		var got replayBody
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || got.ExtraData != want.ExtraData ||
			len(got.Pieces) != 1 || got.Pieces[0].PieceCID != want.Pieces[0].PieceCID {
			t.Errorf("replayed commit changed the authorization or piece: %+v, %v", got, err)
		}
		w.Header().Set("Location", replayStatusPath)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET "+replayStatusPath, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"dataSetId":6011,"txStatus":"pending","txHash":%q,"piecesAdded":false}`, replayHash)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, &pulls
}

func TestReplaySynapseV080Authorization(t *testing.T) {
	ctx := t.Context()
	raw, err := os.ReadFile("testdata/synapse-go-v0.8.0-pull.json")
	if err != nil {
		t.Fatal(err)
	}
	var want replayBody
	if err := json.Unmarshal(raw, &want); err != nil || len(want.Pieces) != 1 {
		t.Fatalf("invalid pull fixture: %v", err)
	}

	// The v0.8.0 authorization binds the test wallet to client data set 7011.
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{})
	pipeline := seedCopyPipelineAt(t, runtime, model.StorageCopyStatusPending, 1)
	row := bindCopyTask(t, runtime, pipeline.target, model.TaskTypeStoragePull)
	target := testutil.NewMockDataSetTarget(pipeline.targetSet.ProviderID.SDK(), pipeline.targetSet.DataSetID.SDK(), nil)
	target.ClientDataSetIDValue = pipeline.targetClient
	ref, ok := target.DataSetRef()
	if !ok || !ref.ClientDataSetID().Equal(sdktypes.NewBigInt(7011)) || !ref.DataSetID().Equal(sdktypes.NewBigInt(want.DataSetID)) {
		t.Fatalf("unexpected target data set: %+v", ref)
	}
	sources, err := runtime.repos.Contents.ListReadableCommittedCopies(ctx, pipeline.upload.ID)
	if err != nil || len(sources) != 1 {
		t.Fatalf("sources = %v, %v", sources, err)
	}
	source := sources[0]
	if source.PieceCID != want.Pieces[0].PieceCID || source.RetrievalURL != want.Pieces[0].SourceURL {
		t.Fatal("the source does not match the signed fixture")
	}
	const attemptID = "saved-pull"
	if err := runtime.repos.Contents.ReservePullRequest(ctx, repository.ReservePullRequestInput{
		CopyID: pipeline.target.ID, Generation: *row.Generation, TaskID: row.ID, AttemptID: attemptID,
		SourceProviderID: &source.ProviderID, SourceDataSetID: &source.DataSetID, SourcePieceID: &source.PieceID,
		SourcePieceCID: source.PieceCID, SourceRetrievalURL: source.RetrievalURL, ExtraDataHex: strings.TrimPrefix(want.ExtraData, "0x"),
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Microsecond)
	checkpoint := fmt.Sprintf(`{%s, "attempt_id":%q, "accepted":true, "next_request_at":%q}`,
		synapseV080Identity, attemptID, deadline.Format(time.RFC3339Nano))
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = ?, resume_mode = ? WHERE id = ?`,
		json.RawMessage(checkpoint), model.TaskResumeModeRecover, row.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}

	server, pulls := serveReplayRequests(t, want)
	client, err := pdp.New(server.URL, pdp.WithHTTPClient(server.Client()), pdp.WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	identity := target.ContextIdentity()
	reader := replayDataSet{record: warmstorage.DataSetInfo{
		DataSetID: ref.DataSetID(), ClientDataSetID: ref.ClientDataSetID(), ProviderID: ref.ProviderID(),
		Payer: identity.Payer, StorageTermsID: new(common.Hash),
	}}
	target.ServiceURLValue = server.URL
	ds, err := storage.NewDataSetContext(target.GetProviderInfo(), client, nil, ref,
		storage.WithChainID(identity.ChainID), storage.WithPayer(identity.Payer),
		storage.WithRecordKeeper(identity.RecordKeeper), storage.WithFWSSDataSetReader(reader))
	if err != nil {
		t.Fatal(err)
	}
	target.SubmitPullFunc = ds.SubmitPull
	target.SubmitCommitFunc = ds.SubmitCommit
	runtime.storage.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
		return target, nil
	}
	waiting := runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	if pulls.Load() != 0 || waiting.WaitReason == nil || *waiting.WaitReason != storagepull.WaitQueueFull || !waiting.AvailableAt.Equal(deadline) {
		t.Fatalf("pulls = %d, want no request before %s: %s", pulls.Load(), deadline, describeTask(waiting))
	}
	expirePullQueueDeadline(t, runtime, waiting)
	wakeTask(t, runtime, row.ID)
	waiting = runOneStorageTask(t, runtime, waiting, model.TaskStatusPending)
	if pulls.Load() != 1 || waiting.RetryCount != 0 || waiting.WaitReason == nil || *waiting.WaitReason != "provider_confirmation" {
		t.Fatalf("pulls = %d, want one replay awaiting confirmation: %s", pulls.Load(), describeTask(waiting))
	}

	attempt, err := runtime.repos.Contents.GetPullAttempt(ctx, attemptID, pipeline.target.ContentID, pipeline.target.StorageDataSetID)
	if err != nil {
		t.Fatal(err)
	}
	sent := (&storagecommit.Advancer{}).Send(ctx, storagecommit.Commit{
		Target: target, Pieces: []cid.Cid{pipeline.pieceCID},
		Request: storagecommit.Request{ExtraDataHex: &attempt.ExtraDataHex},
	}, nil)
	sub := sent.Submission
	if sent.Kind != storagecommit.SendAccepted || sub == nil || sub.TransactionID != replayHash || sub.StatusURL != server.URL+replayStatusPath {
		t.Fatalf("commit receipt = %+v, %v", sub, sent.Err)
	}
	status, err := ds.GetCommitStatus(ctx, sub.StatusURL)
	if err != nil || status == nil || status.TransactionID != replayHash || status.State != storage.CommitStatePending {
		t.Fatalf("commit status = %+v, %v", status, err)
	}
}
