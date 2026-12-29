package task_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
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
	commitStatusPrefix = "/pdp/data-sets/6011/pieces/added/"
	savedCommitHash    = "0x2222222222222222222222222222222222222222222222222222222222222222"
	replayHash         = "0x1111111111111111111111111111111111111111111111111111111111111111"
	replayStatusPath   = commitStatusPrefix + replayHash
)

func replayAuthorization(t *testing.T) replayBody {
	t.Helper()
	raw, err := os.ReadFile("testdata/synapse-go-v0.8.0-pull.json")
	if err != nil {
		t.Fatal(err)
	}
	var want replayBody
	if err := json.Unmarshal(raw, &want); err != nil || len(want.Pieces) != 1 {
		t.Fatalf("invalid pull fixture: %v", err)
	}
	return want
}

type replayProvider struct {
	*testutil.MockStorageTarget
	pulls, commits atomic.Int32
}

func bindReplayProvider(t *testing.T, runtime handlerTestRuntime, pipeline seededCopyPipeline, want replayBody, mux *http.ServeMux) *replayProvider {
	t.Helper()
	target := &replayProvider{
		MockStorageTarget: testutil.NewMockDataSetTarget(pipeline.targetSet.ProviderID.SDK(), pipeline.targetSet.DataSetID.SDK(), nil),
	}
	target.ClientDataSetIDValue = pipeline.targetClient
	ref, ok := target.DataSetRef()
	if !ok || !ref.ClientDataSetID().Equal(sdktypes.NewBigInt(7011)) || !ref.DataSetID().Equal(sdktypes.NewBigInt(want.DataSetID)) ||
		pipeline.pieceCID.String() != want.Pieces[0].PieceCID {
		t.Fatalf("unexpected replay target: %+v, %s", ref, pipeline.pieceCID)
	}
	mux.HandleFunc("POST /pdp/piece/pull", func(w http.ResponseWriter, r *http.Request) {
		target.pulls.Add(1)
		var got replayBody
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("replayed pull differs from v0.8.0: %+v, %v", got, err)
		}
		_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
	})
	mux.HandleFunc("POST /pdp/data-sets/6011/pieces", func(w http.ResponseWriter, r *http.Request) {
		target.commits.Add(1)
		var got replayBody
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || got.ExtraData != want.ExtraData ||
			len(got.Pieces) != 1 || got.Pieces[0].PieceCID != want.Pieces[0].PieceCID {
			t.Errorf("replayed commit changed the authorization or piece: %+v, %v", got, err)
		}
		w.Header().Set("Location", replayStatusPath)
		w.WriteHeader(http.StatusCreated)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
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
	target.GetCommitStatusFunc = func(ctx context.Context, url string) (*storage.CommitStatus, error) {
		return ds.GetCommitStatus(ctx, url)
	}
	runtime.storage.OpenDataSetTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
		return target, nil
	}
	return target
}

func TestReplaySynapseV080Authorization(t *testing.T) {
	ctx := t.Context()
	want := replayAuthorization(t)
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{})
	pipeline := seedCopyPipelineAt(t, runtime, model.StorageCopyStatusPending, 1)
	row := bindCopyTask(t, runtime, pipeline.target, model.TaskTypeStoragePull)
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

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+replayStatusPath, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"dataSetId":6011,"txStatus":"pending","txHash":%q,"piecesAdded":false}`, replayHash)
	})
	target := bindReplayProvider(t, runtime, pipeline, want, mux)
	waiting := runOneStorageTask(t, runtime, row, model.TaskStatusPending)
	if target.pulls.Load() != 0 || waiting.WaitReason == nil || *waiting.WaitReason != storagepull.WaitQueueFull || !waiting.AvailableAt.Equal(deadline) {
		t.Fatalf("pulls = %d, want no request before %s: %s", target.pulls.Load(), deadline, describeTask(waiting))
	}
	expirePullQueueDeadline(t, runtime, waiting)
	wakeTask(t, runtime, row.ID)
	waiting = runOneStorageTask(t, runtime, waiting, model.TaskStatusPending)
	if target.pulls.Load() != 1 || waiting.RetryCount != 0 || waiting.WaitReason == nil || *waiting.WaitReason != "provider_confirmation" {
		t.Fatalf("pulls = %d, want one replay awaiting confirmation: %s", target.pulls.Load(), describeTask(waiting))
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
	if sent.Kind != storagecommit.SendAccepted || sub == nil || sub.TransactionID != replayHash || sub.StatusURL != target.ServiceURL()+replayStatusPath {
		t.Fatalf("commit receipt = %+v, %v", sub, sent.Err)
	}
	status, err := target.GetCommitStatus(ctx, sub.StatusURL)
	if err != nil || status == nil || status.TransactionID != replayHash || status.State != storage.CommitStatePending {
		t.Fatalf("commit status = %+v, %v", status, err)
	}
}

type replayCommitNonces struct {
	testutil.MockCommitNonces
	t    *testing.T
	want *big.Int
}

func (n *replayCommitNonces) ClientNonce(ctx context.Context, nonce sdktypes.BigInt) (synapse.ClientNonceState, error) {
	if nonce.Big().Cmp(n.want) != 0 {
		n.t.Errorf("queried nonce %s, want %s", nonce, n.want)
	}
	return n.MockCommitNonces.ClientNonce(ctx, nonce)
}

type commitReplay struct {
	registrationFixture
	target                  *replayProvider
	chain                   *replayCommitNonces
	task                    *model.Task
	extra                   []byte
	piece                   cid.Cid
	savedPolls, replayPolls atomic.Int32
}

func newCommitReplay(t *testing.T, age time.Duration) *commitReplay {
	t.Helper()
	ctx := t.Context()
	want := replayAuthorization(t)
	extraHex := strings.TrimPrefix(want.ExtraData, "0x")
	extra, err := hex.DecodeString(extraHex)
	if err != nil || len(extra) < 32 {
		t.Fatalf("invalid v0.8.0 authorization: %v", err)
	}
	chain := &replayCommitNonces{t: t, want: new(big.Int).SetBytes(extra[:32])}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{commitNonces: chain})
	pipeline := seedCopyPipelineAt(t, runtime, model.StorageCopyStatusPieceReady, 1)
	f := &commitReplay{
		registrationFixture: registrationFixture{runtime: runtime, dataSet: pipeline.targetSet},
		chain:               chain, extra: extra, piece: pipeline.pieceCID,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+commitStatusPrefix+savedCommitHash, func(w http.ResponseWriter, _ *http.Request) {
		f.savedPolls.Add(1)
		_, _ = fmt.Fprint(w, `{"txHash":`)
	})
	mux.HandleFunc("GET "+replayStatusPath, func(w http.ResponseWriter, _ *http.Request) {
		if f.replayPolls.Add(1) == 1 {
			_, _ = fmt.Fprint(w, `{"txHash":`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"dataSetId":6011,"txHash":%q,"confirmedTxHash":%q,"txStatus":"confirmed","addMessageOk":true,"piecesAdded":true,"pieceCount":1,"confirmedPieceIds":[50]}`, replayHash, replayHash)
	})
	f.target = bindReplayProvider(t, runtime, pipeline, want, mux)

	sentAt := time.Now().UTC().Add(-age).Truncate(time.Microsecond)
	id, taskID := f.collectAt(t, "saved-commit", sentAt, pipeline.target)
	repo := runtime.repos.Contents
	if _, err := repo.SealCommitRequest(ctx, repository.SealCommitRequestInput{
		RequestID: id, TaskID: taskID, Now: sentAt, ExtraDataHex: extraHex,
		Members: []repository.SealMember{{CopyID: pipeline.target.ID, ContentID: pipeline.target.ContentID, PieceCID: f.piece.String()}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.BeginCommitSubmission(ctx, repository.BeginCommitSubmissionInput{RequestID: id, TaskID: taskID, Now: sentAt}); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordCommitSubmission(ctx, repository.CommitSubmissionInput{
		CommitSendInput: repository.CommitSendInput{RequestID: id, TaskID: taskID, Sends: 1, Now: sentAt},
		TxHash:          savedCommitHash, StatusURL: f.target.ServiceURL() + commitStatusPrefix + savedCommitHash,
	}); err != nil {
		t.Fatal(err)
	}
	checkpoint := fmt.Sprintf(`{%s, "request_id":%q, "transaction_id":%q, "sends":1, "sent_at":%q, "next_resend_at":%q}`,
		synapseV080Identity, id, savedCommitHash, sentAt.Format(time.RFC3339Nano), sentAt.Add(5*time.Minute).Format(time.RFC3339Nano))
	if _, err := runtime.db.NewRaw(`UPDATE tasks SET checkpoint_json = ?, resume_mode = ? WHERE id = ?`,
		json.RawMessage(checkpoint), model.TaskResumeModeRecover, taskID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	f.task, err = runtime.repos.Tasks.GetByID(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *commitReplay) land(piece cid.Cid) {
	f.chain.ConsumeRequest(f.extra, f.dataSet.DataSetID.SDK(), sdktypes.NewBigInt(50), []cid.Cid{piece})
}

func (f *commitReplay) step(t *testing.T, status model.TaskStatus, batch storagecommit.RequestStatus, posts int32) *storagecommit.Request {
	t.Helper()
	expected, other := &f.savedPolls, &f.replayPolls
	if f.target.commits.Load() > 0 {
		expected, other = other, expected
	}
	polls, unexpected, reads := expected.Load(), other.Load(), f.chain.Reads()
	wakeTask(t, f.runtime, f.task.ID)
	f.task = runOneStorageTask(t, f.runtime, f.task, status)
	got := f.request(t, f.task.SubjectKey)
	if expected.Load() == polls || other.Load() != unexpected || f.chain.Reads() == reads {
		t.Fatalf("expected checks of the current receipt and nonce: %s", describeTask(f.task))
	}
	if got.Status != batch || f.target.commits.Load() != posts || got.Sends != 1+int(posts) {
		t.Fatalf("batch %s, %d sends, %d POSTs, want %s and %d POSTs", got.Status, got.Sends, f.target.commits.Load(), batch, posts)
	}
	hash := savedCommitHash
	if posts > 0 {
		hash = replayHash
	}
	if got.TxHash == nil || *got.TxHash != hash || got.StatusURL == nil || *got.StatusURL != f.target.ServiceURL()+commitStatusPrefix+hash ||
		got.ExtraDataHex == nil || *got.ExtraDataHex != hex.EncodeToString(f.extra) {
		t.Fatalf("lost authorization or submission evidence for %s: %+v", hash, got)
	}
	return got
}

func TestReplaySynapseV080Commit(t *testing.T) {
	t.Run("confirmed by nonce", func(t *testing.T) {
		f := newCommitReplay(t, 6*time.Minute)
		f.land(f.piece)
		got := f.step(t, model.TaskStatusCompleted, storagecommit.RequestStatusConfirmed, 0)
		if got.FirstPieceID == nil || got.FirstPieceID.String() != "50" || got.ConfirmedTxHash != nil {
			t.Fatalf("unexpected nonce confirmation: %+v", got)
		}
	})
	t.Run("conflicting piece", func(t *testing.T) {
		f := newCommitReplay(t, 6*time.Minute)
		f.land(testPieceCID(t, "other"))
		got := f.step(t, model.TaskStatusFailed, storagecommit.RequestStatusSubmitted, 0)
		if got.AttentionCode == nil || *got.AttentionCode != string(storagecommit.AttentionSubmissionMismatch) ||
			f.task.FailureReason == nil || *f.task.FailureReason != *got.AttentionCode {
			t.Fatalf("expected submission mismatch: %s", describeTask(f.task))
		}
	})
	t.Run("unreadable receipt before attention", func(t *testing.T) {
		f := newCommitReplay(t, 6*time.Minute)
		got := f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 0)
		if got.AttentionAt != nil || f.task.ResumeMode != model.TaskResumeModeRecover || f.task.RetryCount != 0 {
			t.Fatalf("expected continued observation: %s", describeTask(f.task))
		}
	})

	flaggedReplay := func(t *testing.T) *commitReplay {
		t.Helper()
		f := newCommitReplay(t, 20*time.Minute)
		got := f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 0)
		if got.AttentionCode == nil || *got.AttentionCode != string(storagecommit.AttentionConfirmationTimeout) ||
			f.task.ResumeMode != model.TaskResumeModeRecover {
			t.Fatalf("expected confirmation timeout: %s", describeTask(f.task))
		}
		return f
	}
	t.Run("saved resend deadline has not passed", func(t *testing.T) {
		f := flaggedReplay(t)
		deadline := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
		if _, err := f.runtime.db.NewRaw(`UPDATE tasks
			SET checkpoint_json = jsonb_set(checkpoint_json, '{next_resend_at}', to_jsonb(?::text), false)
			WHERE id = ?`, deadline.Format(time.RFC3339Nano), f.task.ID).Exec(t.Context()); err != nil {
			t.Fatal(err)
		}
		f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 0)
		if f.task.ResumeMode != model.TaskResumeModeRecover || !f.task.AvailableAt.Equal(deadline) {
			t.Fatalf("expected recovery at the saved deadline %s: %s", deadline, describeTask(f.task))
		}
	})
	t.Run("data set no longer writable", func(t *testing.T) {
		f := flaggedReplay(t)
		f.target.CheckWritableFunc = func(context.Context) error { return storage.ErrDataSetUnavailable }
		f.step(t, model.TaskStatusCompleted, storagecommit.RequestStatusAbandoned, 0)
	})
	t.Run("nonce read failed", func(t *testing.T) {
		f := flaggedReplay(t)
		f.chain.Err = errors.New("RPC unavailable")
		f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 0)
		if f.task.ResumeMode != model.TaskResumeModeRecover {
			t.Fatalf("expected recovery after nonce read failed: %s", describeTask(f.task))
		}
	})

	readyToResend := func(t *testing.T) *commitReplay {
		t.Helper()
		f := flaggedReplay(t)
		f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 0)
		if f.task.ResumeMode != model.TaskResumeModeExecute {
			t.Fatalf("expected execute after recovery: %s", describeTask(f.task))
		}
		return f
	}
	t.Run("landed before execute", func(t *testing.T) {
		f := readyToResend(t)
		f.land(f.piece)
		f.step(t, model.TaskStatusCompleted, storagecommit.RequestStatusConfirmed, 0)
	})
	t.Run("resend", func(t *testing.T) {
		f := readyToResend(t)
		sent := f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 1)
		if f.task.ResumeMode != model.TaskResumeModeRecover || sent.LastSentAt == nil {
			t.Fatalf("expected observation after resend: %s", describeTask(f.task))
		}
		f.step(t, model.TaskStatusPending, storagecommit.RequestStatusSubmitted, 1)
		if f.task.ResumeMode != model.TaskResumeModeRecover || !f.task.AvailableAt.Equal(sent.LastSentAt.Add(10*time.Minute)) {
			t.Fatalf("lost resend deadline: %s", describeTask(f.task))
		}
		f.land(f.piece)
		got := f.step(t, model.TaskStatusCompleted, storagecommit.RequestStatusConfirmed, 1)
		if got.ConfirmedTxHash == nil || *got.ConfirmedTxHash != replayHash {
			t.Fatalf("expected confirmation of the new transaction: %+v", got)
		}
	})
}
