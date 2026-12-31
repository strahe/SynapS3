package repository_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
)

func newEmptyVersion(bucketID int64, key string) *model.ObjectVersion {
	version := newObjectVersion(bucketID, key, model.NewVersionID(), 0)
	version.ETag = "empty"
	return version
}

func TestObjectRepo_EmptyVersionAndDeleteMarker(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "empty-version-read")
	version := newEmptyVersion(bucket.ID, "empty.txt")
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, version.Key, model.NewVersionID()); err != nil {
		t.Fatal(err)
	}
	got, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	digest := sha256.Sum256(nil)
	if err != nil || !got.IsEmpty() || got.State != model.ObjectStateEmpty || got.Checksum != hex.EncodeToString(digest[:]) ||
		got.ContentID != nil || got.InCache || got.InFilecoin {
		t.Fatalf("empty version = %+v, err=%v", got, err)
	}
	marker, err := repos.Objects.GetCurrentVersionByBucketAndKey(ctx, bucket.ID, version.Key)
	if err != nil || marker == nil || !marker.IsDeleteMarker || marker.IsEmpty() || marker.State == model.ObjectStateEmpty || marker.Checksum != "" {
		t.Fatalf("delete marker = %+v, err=%v", marker, err)
	}
}

func TestObjectRepo_OverviewCountsEmptyVersions(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "empty-version-overview")
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, newEmptyVersion(bucket.ID, "empty.txt")); err != nil {
		t.Fatal(err)
	}
	if _, err := createVersion(t, repos, newObjectVersion(bucket.ID, "cached.txt", model.NewVersionID(), 10)); err != nil {
		t.Fatalf("create cached version: %v", err)
	}

	snapshot, err := repos.Objects.OverviewSnapshot(ctx)
	if err != nil {
		t.Fatalf("OverviewSnapshot: %v", err)
	}
	byState := make(map[string]repository.ObjectStateAggregate, len(snapshot.States))
	for _, row := range snapshot.States {
		byState[row.State] = row
	}
	if got := byState[string(model.ObjectStateEmpty)]; got.Count != 1 || got.TotalSize != 0 {
		t.Fatalf("empty aggregate = count:%d size:%d, want 1/0", got.Count, got.TotalSize)
	}
	if got := byState[string(model.ObjectStateCached)]; got.Count != 1 || got.TotalSize != 10 {
		t.Fatalf("cached aggregate = count:%d size:%d, want 1/10", got.Count, got.TotalSize)
	}
	if snapshot.Attention.NeedsAttention != 0 || snapshot.Attention.Unavailable != 0 {
		t.Fatalf("overview attention = %#v, want none", snapshot.Attention)
	}
}

func TestObjectRepo_RestoreEmptyVersionChecksMetadata(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "empty-version-restore")
	source := newEmptyVersion(bucket.ID, "file.txt")
	current := newEmptyVersion(bucket.ID, source.Key)
	for _, v := range []*model.ObjectVersion{source, current} {
		if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	restored := newEmptyVersion(bucket.ID, source.Key)
	if _, err := repos.Objects.CreateRestoredVersionAndSetCurrent(ctx, restored, source.VersionID, current.VersionID); !errors.Is(err, repository.ErrAlreadyCurrent) {
		t.Fatalf("restore identical version: %v, want already current", err)
	}
	changed := newEmptyVersion(bucket.ID, source.Key)
	changed.ContentType = "application/json"
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, changed); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Objects.CreateRestoredVersionAndSetCurrent(ctx, restored, source.VersionID, changed.VersionID); err != nil {
		t.Fatalf("restore after content type change: %v", err)
	}
}

func TestObjectRepo_IfChangedComparesEmptyVersionMetadata(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	bucket := seedBucket(t, db, "empty-version-if-changed")
	write := func(value string) repository.ObjectVersionWriteResult {
		t.Helper()
		version := newEmptyVersion(bucket.ID, "file.txt")
		version.Metadata = map[string]string{"key": value}
		result, err := repos.Objects.CreateVersionAndSetCurrentIfChanged(t.Context(), version)
		if err != nil {
			t.Fatalf("CreateVersionAndSetCurrentIfChanged(%q): %v", value, err)
		}
		return result
	}

	first := write("abc")
	if repeated := write("abc"); repeated.Created || repeated.VersionID != first.VersionID {
		t.Fatalf("identical write = %+v, want the current version %s reused", repeated, first.VersionID)
	}
	if changed := write("abd"); !changed.Created || changed.VersionID == first.VersionID {
		t.Fatalf("write of different metadata = %+v, want a new version", changed)
	}
}

func TestObjectRepo_PermanentDeleteOfEmptyVersionLeavesOthers(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "empty-version-delete")
	deleted := newEmptyVersion(bucket.ID, "deleted.txt")
	kept := newEmptyVersion(bucket.ID, "kept.txt")
	for _, version := range []*model.ObjectVersion{deleted, kept} {
		if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
			t.Fatalf("create %s: %v", version.Key, err)
		}
	}

	result, err := repos.Objects.DeleteObjectVersionPermanently(ctx, repository.DeleteObjectVersionInput{
		BucketID: bucket.ID, Key: deleted.Key, VersionID: deleted.VersionID,
	})
	if err != nil {
		t.Fatalf("DeleteObjectVersionPermanently: %v", err)
	}
	if result.ContentID != nil || result.StorageCleanup != nil {
		t.Fatalf("delete result = %+v, want no content and no storage cleanup", result)
	}
	if got, err := repos.Objects.GetVersionByID(ctx, deleted.VersionID); err != nil || got != nil {
		t.Fatalf("deleted version = %v err=%v, want absent", got, err)
	}
	got, err := repos.Objects.GetCurrentVersionByBucketAndKey(ctx, bucket.ID, kept.Key)
	if err != nil || got == nil || !got.IsEmpty() || got.VersionID != kept.VersionID {
		t.Fatalf("kept version = %v err=%v, want the other empty version", got, err)
	}
}
