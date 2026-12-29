package task_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/piece"
	sdktypes "github.com/strahe/synapse-go/types"
)

func TestPullUsesSavedRetrievalURL(t *testing.T) {
	for _, tc := range testutil.RetrievalCases() {
		t.Run(tc.Name, func(t *testing.T) {
			t.Run("replica", func(t *testing.T) { testRetrievalPull(t, tc, pullScenario{}) })
			t.Run("replacement", func(t *testing.T) { testRetrievalPull(t, tc, pullScenario{replacement: true}) })
			if tc.Redirect != "" && tc.NotFound {
				t.Run("replacement with cache", func(t *testing.T) {
					testRetrievalPull(t, tc, pullScenario{replacement: true, cached: true})
				})
			}
			if tc.Redirect != "" && !tc.NotFound {
				t.Run("resume after source URL changes", func(t *testing.T) {
					testRetrievalPull(t, tc, pullScenario{resume: true})
				})
			}
		})
	}
}

type pullScenario struct {
	replacement, cached, resume bool
}

func (s pullScenario) seed(t *testing.T, runtime handlerTestRuntime, payload []byte) seededCopyPipeline {
	t.Helper()
	ctx := t.Context()
	var pipeline seededCopyPipeline
	if s.replacement {
		target, _, seeded := seedReplacementPullTarget(t, runtime, s.cached)
		binding, err := runtime.repos.Contents.GetDataSetBindingByID(ctx, target.StorageDataSetID)
		if err != nil {
			t.Fatal(err)
		}
		pipeline = seeded
		pipeline.target, pipeline.targetSet, pipeline.targetClient = target, binding, binding.ClientDataSetID.SDK()
	} else {
		pipeline = seedCopyPipeline(t, runtime, model.StorageCopyStatusPending)
		version := &model.ObjectVersion{
			VersionID: model.NewVersionID(), BucketID: pipeline.upload.BucketID, Key: "peer-pull",
			ContentID: &pipeline.upload.ID, Size: pipeline.upload.ContentSize, ETag: "etag",
		}
		if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
			t.Fatal(err)
		}
	}
	if s.cached {
		bucket, err := runtime.repos.Buckets.GetByID(ctx, pipeline.upload.BucketID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := runtime.cache.Put(ctx, bucket.Name, model.ContentCacheKey(pipeline.upload.ID), bytes.NewReader(payload), pipeline.upload.ContentSize); err != nil {
			t.Fatal(err)
		}
	}
	return pipeline
}

type retrievalTarget struct {
	server *httptest.Server
	nonces testutil.MockCommitNonces
	parked atomic.Pointer[cid.Cid]
}

func (target *retrievalTarget) FindParkedPiece(_ context.Context, _ string, id cid.Cid) (synapse.ParkedPieceState, error) {
	if got := target.parked.Load(); got != nil && got.Equals(id) {
		return synapse.ParkedPieceReady, nil
	}
	return synapse.ParkedPieceMissing, nil
}

func (target *retrievalTarget) servePull(t *testing.T, mux *http.ServeMux, source *http.Client, url string, pipeline seededCopyPipeline, resume bool) {
	t.Helper()
	id := pipeline.pieceCID.String()
	dataSetID, _ := pipeline.targetSet.DataSetID.SDK().Uint64()
	var accepted atomic.Bool
	mux.HandleFunc("POST /pdp/piece/pull", func(w http.ResponseWriter, r *http.Request) {
		var body replayBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.DataSetID != dataSetID || len(body.Pieces) != 1 ||
			body.Pieces[0].SourceURL != url || body.Pieces[0].PieceCID != id {
			t.Errorf("pull for data set %d = %+v, error = %v, want %s from %s for data set %d", body.DataSetID, body.Pieces, err, id, url, dataSetID)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if resume && !accepted.Swap(true) {
			_, _ = fmt.Fprint(w, `{"status":"pending","pieces":[]}`)
			return
		}
		resp, err := source.Get(body.Pieces[0].SourceURL)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		status := "failed"
		if resp.StatusCode == http.StatusOK {
			got, err := piece.Calculate(resp.Body)
			if err != nil {
				t.Error(err)
			} else if got.CIDv2.Equals(pipeline.pieceCID) {
				target.parked.Store(&got.CIDv2)
				status = "complete"
			}
		} else if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s returned %s", url, resp.Status)
		}
		_, _ = fmt.Fprintf(w, `{"status":%q,"pieces":[{"pieceCid":%q,"status":%q}]}`, status, id, status)
	})
}

func testRetrievalPull(t *testing.T, tc testutil.RetrievalCase, scenario pullScenario) {
	t.Helper()
	ctx := t.Context()
	target := &retrievalTarget{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{
		cache: newLocalTestFilesystem(t), policy: cache.EvictionPolicyNone, commitNonces: &target.nonces, parkedPieces: target,
	})
	payload := bytes.Repeat([]byte("s"), 128)
	pipeline := scenario.seed(t, runtime, payload)
	id := pipeline.pieceCID.String()
	source, url := tc.Serve(t, pipeline.pieceCID, payload)
	setSourceURL := func(url string) {
		t.Helper()
		if _, err := runtime.db.NewUpdate().Model((*model.StorageCopy)(nil)).Set("retrieval_url = ?", url).
			Where("id = ?", pipeline.source.ID).Exec(ctx); err != nil {
			t.Fatal(err)
		}
	}
	setSourceURL(url)
	mux := http.NewServeMux()
	target.servePull(t, mux, source.Client(), url, pipeline, scenario.resume)
	if scenario.cached {
		target.serveCacheRestore(t, mux, payload, pipeline.pieceCID)
	}
	target.server = httptest.NewServer(mux)
	defer target.server.Close()
	bindPullPaymentTarget(t, runtime, pipeline, target.server, 0)

	row := bindCopyTask(t, runtime, pipeline.target, model.TaskTypeStoragePull)
	currentURL := url
	if scenario.resume {
		row = runOneStorageTask(t, runtime, row, model.TaskStatusPending)
		if row.WaitReason == nil || *row.WaitReason != "provider_confirmation" {
			t.Fatalf("expected accepted pull, got %s", describeTask(row))
		}
		currentURL = source.URL + "/moved/public/" + id
		setSourceURL(currentURL)
		wakeTask(t, runtime, row.ID)
	}
	wantStatus := model.TaskStatusCompleted
	failed := tc.NotFound || tc.Corrupt
	if failed && !scenario.cached {
		wantStatus = model.TaskStatusFailed
	}
	result := runOneStorageTask(t, runtime, row, wantStatus)
	var attempt storagepull.Attempt
	if err := runtime.db.NewSelect().Model(&attempt).Where("content_id = ?", pipeline.upload.ID).Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if original := loadCopy(t, runtime, pipeline.source.ID); original.RetrievalURL == nil || *original.RetrievalURL != currentURL {
		t.Fatalf("source URL changed during transfer: %+v", original)
	}
	wantAttempt := storagepull.AttemptStatusAttempted
	if failed {
		wantAttempt = storagepull.AttemptStatusAbandoned
	}
	if attempt.SourceRetrievalURL != url || attempt.SourcePieceCID != id || attempt.ResolvedAt == nil ||
		attempt.Status != wantAttempt || failed && target.parked.Load() != nil {
		t.Fatalf("pull from %s = %s, parked %v, want %s", attempt.SourceRetrievalURL, attempt.Status, target.parked.Load(), wantAttempt)
	}
	saved := loadCopy(t, runtime, pipeline.target.ID)
	method := model.StorageCopyTransferMethodPeerPull
	if scenario.cached {
		method = model.StorageCopyTransferMethodCacheRestore
		if saved.TransferMethod != method || saved.ActiveTaskID == nil {
			t.Fatalf("missing cache restore after failed pull: %+v", saved)
		}
		store, err := runtime.repos.Tasks.GetByID(ctx, *saved.ActiveTaskID)
		if err != nil || store == nil || store.Type != model.TaskTypeStorageStore {
			t.Fatalf("restore task = %+v, error = %v", store, err)
		}
		runOneStorageTask(t, runtime, store, model.TaskStatusCompleted)
		saved = loadCopy(t, runtime, saved.ID)
	} else if failed {
		reason := "pull_failed"
		if scenario.replacement {
			reason = "migration_cache_missing"
		}
		if result.FailureReason == nil || *result.FailureReason != reason || saved.TransferMethod != method ||
			saved.RetrievalURL != nil || saved.CommitRequestID != nil {
			t.Fatalf("failed pull = %s, copy = %+v", describeTask(result), saved)
		}
		return
	}
	target.confirm(t, runtime, pipeline, saved, method)
}

func (target *retrievalTarget) confirm(t *testing.T, runtime handlerTestRuntime, pipeline seededCopyPipeline, saved *model.StorageCopy, method model.StorageCopyTransferMethod) {
	t.Helper()
	ctx := t.Context()
	id := pipeline.pieceCID.String()
	parked := target.parked.Load()
	if parked == nil || !parked.Equals(pipeline.pieceCID) {
		t.Fatalf("target has %v, want %s", parked, id)
	}
	if saved.Status != model.StorageCopyStatusPieceReady || saved.CommitRequestID == nil || saved.CommitTaskID == nil {
		t.Fatalf("copy not ready to commit: %+v", saved)
	}
	if _, err := runtime.repos.Contents.SealCommitRequest(ctx, repository.SealCommitRequestInput{
		RequestID: *saved.CommitRequestID, TaskID: *saved.CommitTaskID, ExtraDataHex: testutil.CommitExtraDataHex(7),
		Members: []repository.SealMember{{CopyID: saved.ID, ContentID: saved.ContentID, PieceCID: id}},
	}); err != nil {
		t.Fatal(err)
	}
	target.nonces.ConsumeRequest(testutil.CommitExtraData(7), pipeline.targetSet.DataSetID.SDK(), sdktypes.NewBigInt(42), []cid.Cid{*parked})
	commit, err := runtime.repos.Tasks.GetByID(ctx, *saved.CommitTaskID)
	if err != nil {
		t.Fatal(err)
	}
	target.server.URL += "/provider"
	bindPullPaymentTarget(t, runtime, pipeline, target.server, 0)
	runOneStorageTask(t, runtime, commit, model.TaskStatusCompleted)
	saved = loadCopy(t, runtime, saved.ID)
	if saved.Status != model.StorageCopyStatusCommitted || saved.TransferMethod != method ||
		saved.RetrievalURL == nil || *saved.RetrievalURL != target.server.URL+"/public/"+id {
		t.Fatalf("committed copy = %+v, want %s at %s/public/%s", saved, method, target.server.URL, id)
	}
}

func (target *retrievalTarget) serveCacheRestore(t *testing.T, mux *http.ServeMux, payload []byte, want cid.Cid) {
	t.Helper()
	const upload = "/pdp/piece/uploads/12345678-1234-4234-8234-123456789abc"
	var uploaded atomic.Bool
	mux.HandleFunc("POST /pdp/piece/uploads", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", upload)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("PUT "+upload, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, payload) {
			t.Errorf("cache upload = %d bytes, error = %v", len(body), err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		uploaded.Store(true)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST "+upload, func(w http.ResponseWriter, r *http.Request) {
		var body struct{ PieceCID string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.PieceCID != want.String() || !uploaded.Load() {
			t.Errorf("unexpected cache restore finalization: %+v, %v", body, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		target.parked.Store(&want)
	})
}
