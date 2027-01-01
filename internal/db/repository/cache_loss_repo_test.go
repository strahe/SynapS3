package repository_test

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

const cachePayer = "0x00000000000000000000000000000000000000a1"

func boundRepositories(t *testing.T, db *bun.DB) *repository.Repositories {
	t.Helper()
	repos := repository.NewRepositories(db)
	identity, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), repository.BindDeploymentIdentityInput{
		Payer: cachePayer, ChainID: 314159,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.DeploymentIdentity.ConfirmCacheBinding(t.Context(), identity.CacheID); err != nil {
		t.Fatal(err)
	}
	return repos
}

func TestReplaceCacheClearsPresenceAndAbortsIncompleteUploads(t *testing.T) {
	ctx := t.Context()
	database := testDB(t)
	repos := boundRepositories(t, database)
	bucket := seedBucket(t, database, "takeover")

	stored := newObjectVersion(bucket.ID, "stored.bin", model.NewVersionID(), 10)
	if _, err := createVersion(t, repos, stored); err != nil {
		t.Fatal(err)
	}
	providerID, dataSetID, pieceID, url := onChainID(t, "101"), onChainID(t, "201"), onChainID(t, "301"), "https://provider.example/piece"
	seedCommittedUploadCopies(t, database, repos, bucket.ID, *stored.ContentID, "bafk2bzacetakeoverstored",
		[]storageUploadCopySeed{{ProviderID: &providerID, DataSetID: &dataSetID, PieceID: &pieceID, RetrievalURL: &url}})
	eviction := enqueueCacheEvictionTask(t, repos, *stored.ContentID, 0, "takeover-eviction")
	if _, err := database.ExecContext(ctx, "UPDATE object_cache SET cache_active_task_id = ? WHERE content_id = ?", eviction.ID, *stored.ContentID); err != nil {
		t.Fatal(err)
	}

	lost := newObjectVersion(bucket.ID, "lost.bin", model.NewVersionID(), 11)
	if _, err := createVersion(t, repos, lost); err != nil {
		t.Fatal(err)
	}

	parked := newObjectVersion(bucket.ID, "parked.bin", model.NewVersionID(), 12)
	if _, err := createVersion(t, repos, parked); err != nil {
		t.Fatal(err)
	}
	binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID: bucket.ID, ProviderID: onChainID(t, "102"), CopyIndex: 1, CreatedByContentID: *parked.ContentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, *parked.ContentID, []repository.UploadCopyBindingInput{{
		StorageDataSetID: binding.ID, CopyIndex: 1, TransferMethod: model.StorageCopyTransferMethodIngress, ProviderID: binding.ProviderID,
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.NewUpdate().Model((*model.StorageCopy)(nil)).
		Set("status = ?", model.StorageCopyStatusPieceReady).
		Where("content_id = ?", *parked.ContentID).
		Exec(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, newEmptyVersion(bucket.ID, "empty.txt")); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "deleted.bin", model.NewVersionID()); err != nil {
		t.Fatal(err)
	}

	for _, upload := range []struct {
		id, key    string
		status     model.MultipartStatus
		partsSizes []int64
	}{
		{id: "upload-initiated", key: "upload-a", status: model.MultipartStatusInitiated, partsSizes: []int64{5, 7}},
		{id: "upload-completing", key: "upload-b", status: model.MultipartStatusCompleting, partsSizes: []int64{11}},
		{id: "upload-completed", key: "upload-c", status: model.MultipartStatusCompleted, partsSizes: []int64{13}},
	} {
		if err := repos.Multiparts.Create(ctx, &model.MultipartUpload{UploadID: upload.id, BucketID: bucket.ID, Key: upload.key, Status: upload.status}); err != nil {
			t.Fatal(err)
		}
		for i, size := range upload.partsSizes {
			if err := repos.Multiparts.CreatePart(ctx, &model.MultipartPart{UploadID: upload.id, PartNumber: i + 1, Size: size, ETag: fmt.Sprintf("etag-%d", i+1)}); err != nil {
				t.Fatal(err)
			}
		}
	}

	before := readCacheState(t, database)
	cacheID := uuid.NewString()
	if err := repos.DeploymentIdentity.ReplaceCache(ctx, before.identity.cacheID, cacheID); err != nil {
		t.Fatal(err)
	}
	after := readCacheState(t, database)
	if after.identity.cacheID != cacheID || after.identity.boundAt != nil {
		t.Fatalf("identity after rebind = %+v, want pending %s", after.identity, cacheID)
	}
	if len(after.cache) != len(before.cache) {
		t.Fatalf("cache rows after rebind = %d, want %d", len(after.cache), len(before.cache))
	}
	for i, entry := range after.cache {
		was := before.cache[i]
		if !was.InCache || entry.InCache || entry.LostOnTakeover || entry.CachePresenceGeneration != was.CachePresenceGeneration+1 ||
			!reflect.DeepEqual(entry.CacheActiveTaskID, was.CacheActiveTaskID) {
			t.Fatalf("cache row %d after rebind = %+v, was %+v", entry.ContentID, entry, was)
		}
	}
	if entry := after.cacheEntry(*stored.ContentID); entry.CacheActiveTaskID == nil || *entry.CacheActiveTaskID != eviction.ID {
		t.Fatalf("eviction ownership after rebind = %v, want task %d", entry.CacheActiveTaskID, eviction.ID)
	}
	wantStatuses := []string{"upload-completed:completed", "upload-completing:aborted", "upload-initiated:aborted"}
	if !slices.Equal(after.uploads, wantStatuses) || !slices.Equal(after.parts, []string{"upload-completed:1"}) {
		t.Fatalf("uploads after rebind = %v, parts = %v", after.uploads, after.parts)
	}

	if err := repos.DeploymentIdentity.ReplaceCache(ctx, before.identity.cacheID, cacheID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("stale cache replacement = %v, want conflict", err)
	}
	if again := readCacheState(t, database); !again.equal(after) {
		t.Fatalf("state after a stale replacement = %+v, want %+v", again, after)
	}

	if err := repos.DeploymentIdentity.ConfirmCacheBinding(ctx, cacheID); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.DeploymentIdentity.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{Payer: cachePayer, ChainID: 314159, CacheMarker: cacheID}); err != nil {
		t.Fatalf("starting with the empty directory after replacement: %v", err)
	}
}

func encryptedCacheFixture(t *testing.T) commitFixture {
	t.Helper()
	ctx := t.Context()
	db := testDB(t)
	repos := boundRepositories(t, db)
	key, err := testutil.ObjectCrypt().NewBucketKey()
	if err != nil {
		t.Fatal(err)
	}
	bucket := &model.Bucket{
		Name: "encrypted-takeover", Status: model.BucketStatusReady, DefaultCopies: 1, MinimumDurableCopies: 1,
		EncryptionGroupKeyID: &key.GroupKeyID, EncryptionCommitment: &key.Commitment,
	}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID: bucket.ID, ProviderID: onChainID(t, "101"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return commitFixture{db: db, repos: repos, bucket: bucket, dataSetID: binding.ID}
}

func (f commitFixture) pendingEncryptedCopy(t *testing.T, name string) *model.StorageCopy {
	ctx := t.Context()
	t.Helper()
	content, err := f.repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: f.bucket.ID, Checksum: testutil.StorageChecksum(name), ContentSize: 400, RequestedCopies: 1,
		Encryption: &repository.ContentEncryption{PlaintextSize: 128, PlaintextChecksum: testutil.StorageChecksum("plain-" + name)},
	})
	if err != nil {
		t.Fatal(err)
	}
	version := newObjectVersion(f.bucket.ID, name, model.NewVersionID(), 128)
	version.ContentID = &content.ID
	if _, err := createVersion(t, f.repos, version); err != nil {
		t.Fatal(err)
	}
	if err := f.repos.Contents.CreateUploadCopiesForBindings(ctx, content.ID, []repository.UploadCopyBindingInput{{
		StorageDataSetID: f.dataSetID, ProviderID: onChainID(t, "101"), TransferMethod: model.StorageCopyTransferMethodIngress,
	}}); err != nil {
		t.Fatal(err)
	}
	row, err := f.repos.Contents.GetUploadCopyForDataSet(ctx, content.ID, f.dataSetID)
	if err != nil || row == nil {
		t.Fatalf("copy for %s = %+v, err=%v", name, row, err)
	}
	return row
}

func TestRecordUploadLossClosesUnownedCopies(t *testing.T) {
	ctx := t.Context()
	f := encryptedCacheFixture(t)
	row := f.pendingEncryptedCopy(t, "lost")
	markSourceReady(t, f.repos, f.dataSetID)
	ready, err := f.repos.Contents.ListIncompleteCopiesForDataSet(ctx, f.dataSetID)
	if err != nil || len(ready) != 1 || ready[0].ID != row.ID {
		t.Fatalf("copies awaiting transfer = %+v, err=%v", ready, err)
	}
	before := readCacheState(t, f.db).cacheEntry(row.ContentID)
	for _, alreadyLost := range []bool{false, true} {
		if alreadyLost {
			if err := f.repos.Contents.ReopenFailedUploadCopy(ctx, row.ID); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.repos.WithTx(ctx, func(tx *repository.Repositories) error {
			return tx.CacheLocal.RecordUploadLoss(ctx, row.ContentID)
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.repos.Contents.NextCopyWorkGeneration(ctx, ready[0].ID); !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("starting a transfer from a stale ready notification = %v, want conflict", err)
		}
		got := f.copy(t, row.ID)
		if got.Status != model.StorageCopyStatusFailed || got.ActiveTaskID != nil ||
			got.LastError == nil || *got.LastError != repository.CacheLossMessage {
			t.Fatalf("copy after loss = %+v", got)
		}
		if after := readCacheState(t, f.db).cacheEntry(row.ContentID); !after.LostOnTakeover || after.CachePresenceGeneration != before.CachePresenceGeneration+1 {
			t.Fatalf("cache after loss = %+v, already lost = %t", after, alreadyLost)
		}
	}
}

func TestRecordUploadLossWaitsForCopyBinding(t *testing.T) {
	ctx := t.Context()
	f := encryptedCacheFixture(t)
	row := f.pendingEncryptedCopy(t, "binding")
	markSourceReady(t, f.repos, f.dataSetID)
	settled := make(chan error, 1)
	backendPID := make(chan int, 1)
	var owner *model.Task
	if err := f.repos.WithTx(ctx, func(ready *repository.Repositories) error {
		if _, err := ready.Contents.NextCopyWorkGeneration(ctx, row.ID); err != nil {
			return err
		}
		go func() {
			settled <- runPostgresRaceTx(ctx, f.db, backendPID, func(tx *repository.Repositories) error {
				return tx.CacheLocal.RecordUploadLoss(ctx, row.ContentID)
			})
		}()
		waitForPostgresLockWait(t, f.db, "storage_copies", backendPID)
		owner = (commitFixture{repos: ready}).bindWrite(t, row, model.TaskTypeStorageTransferPlan)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := waitPostgresResult(t, settled, "loss settlement"); err != nil {
		t.Fatal(err)
	}
	if got := f.copy(t, row.ID); got.Status != model.StorageCopyStatusPending || got.ActiveTaskID == nil || *got.ActiveTaskID != owner.ID {
		t.Fatalf("copy after concurrent binding = %+v, want pending with owner %d", got, owner.ID)
	}
}

func TestReplaceCacheMarksOnlyLostEncryptedContent(t *testing.T) {
	ctx := t.Context()
	f := encryptedCacheFixture(t)
	db, repos := f.db, f.repos

	lost := f.pendingEncryptedCopy(t, "lost")
	missed := f.pendingEncryptedCopy(t, "missed")
	if err := repos.Objects.ClearContentCachePresence(ctx, missed.ContentID); err != nil {
		t.Fatal(err)
	}
	marked := f.pendingEncryptedCopy(t, "marked")
	if err := repos.WithTx(ctx, func(tx *repository.Repositories) error {
		return tx.CacheLocal.RecordUploadLoss(ctx, marked.ContentID)
	}); err != nil {
		t.Fatal(err)
	}
	parked := f.pendingEncryptedCopy(t, "parked")
	mustExecRaw(t, db, "UPDATE storage_copies SET status = ? WHERE id = ?", model.StorageCopyStatusPieceReady, parked.ID)
	started := f.pendingEncryptedCopy(t, "started")
	store := f.bindWrite(t, started, model.TaskTypeStorageStore)
	const recordAttempt = `UPDATE tasks SET checkpoint_json = '{"stage":"create","attempted_at":"2026-01-01T00:00:00Z"}' WHERE id = ?`
	mustExecRaw(t, db, recordAttempt, store.ID)
	queued := f.pendingEncryptedCopy(t, "queued")
	waiting := f.bindWrite(t, queued, model.TaskTypeStorageStore)

	cacheID := uuid.NewString()
	if err := repos.DeploymentIdentity.ReplaceCache(ctx, readIdentityRow(t, db).cacheID, cacheID); err != nil {
		t.Fatal(err)
	}
	after := readCacheState(t, db)
	check := func(row *model.StorageCopy, wantLost bool, status model.StorageCopyStatus, owner *int64) {
		t.Helper()
		entry := after.cacheEntry(row.ContentID)
		got := f.copy(t, row.ID)
		if entry.ContentID == 0 || entry.InCache || entry.LostOnTakeover != wantLost ||
			got.Status != status || !reflect.DeepEqual(got.ActiveTaskID, owner) {
			t.Fatalf("cache = %+v, copy = %+v, want lost=%t, status=%s, task=%v", entry, got, wantLost, status, owner)
		}
	}
	check(lost, true, model.StorageCopyStatusFailed, nil)
	check(queued, true, model.StorageCopyStatusPending, &waiting.ID)
	check(missed, true, model.StorageCopyStatusFailed, nil)
	check(marked, true, model.StorageCopyStatusFailed, nil)
	check(parked, false, model.StorageCopyStatusPieceReady, nil)
	check(started, false, model.StorageCopyStatusPending, &store.ID)

	recordLoss := func(contentID int64) error {
		return repos.WithTx(ctx, func(tx *repository.Repositories) error {
			return tx.CacheLocal.RecordUploadLoss(ctx, contentID)
		})
	}
	if err := recordLoss(queued.ContentID); err != nil {
		t.Fatal(err)
	}
	mustExecRaw(t, db, recordAttempt, waiting.ID)
	if err := recordLoss(queued.ContentID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("cancellation after a store attempt: %v, want conflict", err)
	}

	states, err := repos.CacheLocal.ListStates(ctx, []int64{lost.ContentID})
	if err != nil {
		t.Fatal(err)
	}
	if restored, err := repos.CacheLocal.RestorePresence(ctx, states[lost.ContentID]); err != nil || !restored {
		t.Fatalf("restoring original cached data = %t, err=%v", restored, err)
	}
	if entry := readCacheState(t, db).cacheEntry(lost.ContentID); !entry.InCache || entry.LostOnTakeover {
		t.Fatalf("restored entry = %+v", entry)
	}
}

func TestReplacementSkipsLostEncryptedContent(t *testing.T) {
	for _, swap := range []bool{false, true} {
		t.Run(fmt.Sprintf("swap=%t", swap), func(t *testing.T) {
			ctx := t.Context()
			f := encryptedCacheFixture(t)
			markSourceReady(t, f.repos, f.dataSetID)
			lost := f.pendingEncryptedCopy(t, "lost")
			f.bindWrite(t, lost, model.TaskTypeStorageStore)
			restored := f.pendingEncryptedCopy(t, "restored")
			if swap {
				if err := f.repos.DeploymentIdentity.ReplaceCache(ctx, readIdentityRow(t, f.db).cacheID, uuid.NewString()); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, id := range []int64{lost.ContentID, restored.ContentID} {
					if err := f.repos.WithTx(ctx, func(tx *repository.Repositories) error {
						return tx.CacheLocal.RecordUploadLoss(ctx, id)
					}); err != nil {
						t.Fatal(err)
					}
				}
			}
			states, err := f.repos.CacheLocal.ListStates(ctx, []int64{restored.ContentID})
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := f.repos.CacheLocal.RestorePresence(ctx, states[restored.ContentID]); err != nil || !ok {
				t.Fatalf("restore = %v, err=%v", ok, err)
			}
			row, coordinator := f.activateReplacement(t)
			targets, done, err := f.repos.Replacements.HandOverSourceWritesBatch(ctx, row.ID, row.TaskGeneration, coordinator.ID, 128)
			if err != nil || !done {
				t.Fatalf("handover targets=%v done=%t err=%v", targets, done, err)
			}
			for _, target := range targets {
				if target.ContentID == lost.ContentID {
					t.Fatal("handed over lost content")
				}
			}
			if _, done, err := f.repos.Replacements.SeedMigrationBatch(ctx, row.ID, 128); err != nil || !done {
				t.Fatalf("seed migration: done=%t err=%v", done, err)
			}
			if target, err := f.repos.Contents.GetUploadCopyForDataSet(ctx, lost.ContentID, row.TargetDataSetID); err != nil || target != nil {
				t.Fatalf("replacement copy for lost content = %+v, err=%v", target, err)
			}
			if target, err := f.repos.Contents.GetUploadCopyForDataSet(ctx, restored.ContentID, row.TargetDataSetID); err != nil || target == nil {
				t.Fatalf("replacement copy for restored content = %+v, err=%v", target, err)
			}
			var count int
			if err := f.db.NewRaw("SELECT count(*) FROM storage_replacement_items WHERE content_id = ?", lost.ContentID).Scan(ctx, &count); err != nil || count != 0 {
				t.Fatalf("migration items for lost content = %d, err=%v", count, err)
			}
		})
	}
}

type cacheState struct {
	identity identityRow
	cache    []model.ObjectCache
	uploads  []string
	parts    []string
}

func readCacheState(t *testing.T, database *bun.DB) cacheState {
	t.Helper()
	state := cacheState{identity: readIdentityRow(t, database)}
	if err := database.NewSelect().Model(&state.cache).Order("content_id").Scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := database.NewRaw("SELECT upload_id || ':' || status FROM multipart_uploads ORDER BY upload_id").Scan(t.Context(), &state.uploads); err != nil {
		t.Fatal(err)
	}
	if err := database.NewRaw("SELECT upload_id || ':' || part_number FROM multipart_parts ORDER BY upload_id, part_number").Scan(t.Context(), &state.parts); err != nil {
		t.Fatal(err)
	}
	return state
}

func (s cacheState) cacheEntry(contentID int64) model.ObjectCache {
	for _, entry := range s.cache {
		if entry.ContentID == contentID {
			return entry
		}
	}
	return model.ObjectCache{}
}

func (s cacheState) equal(other cacheState) bool {
	return s.identity.equal(other.identity) &&
		slices.EqualFunc(s.cache, other.cache, func(a, b model.ObjectCache) bool {
			return a.ContentID == b.ContentID && a.InCache == b.InCache && a.LostOnTakeover == b.LostOnTakeover &&
				a.CachePresenceGeneration == b.CachePresenceGeneration &&
				a.CacheOperationGeneration == b.CacheOperationGeneration &&
				reflect.DeepEqual(a.CacheActiveTaskID, b.CacheActiveTaskID) && a.UpdatedAt.Equal(b.UpdatedAt)
		}) &&
		slices.Equal(s.uploads, other.uploads) && slices.Equal(s.parts, other.parts)
}
