package repository_test

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/uptrace/bun"
)

func TestCacheTakeoverReportsLossAndRebinds(t *testing.T) {
	ctx := t.Context()
	database := testDB(t)
	repos := repository.NewRepositories(database)
	const payer = "0x00000000000000000000000000000000000000a1"
	identity, err := repos.DeploymentIdentity.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{Payer: payer, ChainID: 314159})
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.DeploymentIdentity.ConfirmCacheBinding(ctx, identity.CacheID); err != nil {
		t.Fatal(err)
	}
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

	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, newDatabaseVersion(bucket.ID, "inline.txt", []byte("abc"))); err != nil {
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

	report, err := repos.CacheTakeover.LossReport(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.Payer != payer || report.ChainID != 314159 {
		t.Fatalf("report identity = %s/%d", report.Payer, report.ChainID)
	}
	var versions []string
	for _, version := range report.Versions {
		if version.CreatedAt.IsZero() {
			t.Fatalf("lost version without a creation time: %+v", version)
		}
		versions = append(versions, fmt.Sprintf("%s/%s/%s/%d/%t", version.Bucket, version.Key, version.VersionID, version.Size, version.AtProvider))
	}
	wantVersions := []string{
		fmt.Sprintf("takeover/lost.bin/%s/11/false", lost.VersionID),
		fmt.Sprintf("takeover/parked.bin/%s/12/true", parked.VersionID),
	}
	if !slices.Equal(versions, wantVersions) {
		t.Fatalf("lost versions = %v, want %v", versions, wantVersions)
	}
	var uploads []string
	for _, upload := range report.Uploads {
		if upload.CreatedAt.IsZero() {
			t.Fatalf("upload without a creation time: %+v", upload)
		}
		uploads = append(uploads, fmt.Sprintf("%s/%s/%s/%d/%d", upload.Bucket, upload.Key, upload.UploadID, upload.Parts, upload.Bytes))
	}
	wantUploads := []string{"takeover/upload-a/upload-initiated/2/12", "takeover/upload-b/upload-completing/1/11"}
	if !slices.Equal(uploads, wantUploads) {
		t.Fatalf("uploads in progress = %v, want %v", uploads, wantUploads)
	}

	before := readTakeoverState(t, database)
	cacheID := uuid.NewString()
	if err := repos.CacheTakeover.Rebind(ctx, cacheID); err != nil {
		t.Fatal(err)
	}
	after := readTakeoverState(t, database)
	if after.identity.cacheID != cacheID || after.identity.boundAt != nil {
		t.Fatalf("identity after rebind = %+v, want pending %s", after.identity, cacheID)
	}
	if len(after.cache) != len(before.cache) {
		t.Fatalf("cache rows after rebind = %d, want %d", len(after.cache), len(before.cache))
	}
	for i, entry := range after.cache {
		was := before.cache[i]
		if !was.InCache || entry.InCache || entry.CachePresenceGeneration != was.CachePresenceGeneration+1 ||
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

	if err := repos.CacheTakeover.Rebind(ctx, cacheID); err != nil {
		t.Fatalf("second rebind: %v", err)
	}
	if again := readTakeoverState(t, database); !again.equal(after) {
		t.Fatalf("state after a second rebind = %+v, want %+v", again, after)
	}
	again, err := repos.CacheTakeover.LossReport(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Versions) != 0 || len(again.Uploads) != 0 {
		t.Fatalf("loss report after the takeover = %+v, want nothing left to lose", again)
	}

	if err := repos.DeploymentIdentity.ConfirmCacheBinding(ctx, cacheID); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.DeploymentIdentity.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{Payer: payer, ChainID: 314159, CacheMarker: cacheID}); err != nil {
		t.Fatalf("starting with the empty directory after the takeover: %v", err)
	}
}

type takeoverState struct {
	identity identityRow
	cache    []model.ObjectCache
	uploads  []string
	parts    []string
}

func readTakeoverState(t *testing.T, database *bun.DB) takeoverState {
	t.Helper()
	state := takeoverState{identity: readIdentityRow(t, database)}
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

func (s takeoverState) cacheEntry(contentID int64) model.ObjectCache {
	for _, entry := range s.cache {
		if entry.ContentID == contentID {
			return entry
		}
	}
	return model.ObjectCache{}
}

func (s takeoverState) equal(other takeoverState) bool {
	return s.identity.equal(other.identity) &&
		slices.EqualFunc(s.cache, other.cache, func(a, b model.ObjectCache) bool {
			return a.ContentID == b.ContentID && a.InCache == b.InCache &&
				a.CachePresenceGeneration == b.CachePresenceGeneration &&
				a.CacheOperationGeneration == b.CacheOperationGeneration &&
				reflect.DeepEqual(a.CacheActiveTaskID, b.CacheActiveTaskID) && a.UpdatedAt.Equal(b.UpdatedAt)
		}) &&
		slices.Equal(s.uploads, other.uploads) && slices.Equal(s.parts, other.parts)
}
