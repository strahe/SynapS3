package repository_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
)

func newDatabaseVersion(bucketID int64, key string, data []byte) *model.ObjectVersion {
	version := newObjectVersion(bucketID, key, model.NewVersionID(), int64(len(data)))
	version.InlineData = data
	return version
}

func TestObjectRepo_DatabaseVersionReadsBackItsBytes(t *testing.T) {
	for name, data := range map[string][]byte{
		"zero bytes": nil,
		"some bytes": []byte("abc"),
	} {
		t.Run(name, func(t *testing.T) {
			db := testDB(t)
			repos := repository.NewRepositories(db)
			bucket := seedBucket(t, db, "database-version-read")
			version := newDatabaseVersion(bucket.ID, "small.txt", data)
			if _, err := repos.Objects.CreateVersionAndSetCurrent(t.Context(), version); err != nil {
				t.Fatalf("CreateVersionAndSetCurrent: %v", err)
			}

			got, err := repos.Objects.GetCurrentVersionByBucketAndKey(t.Context(), bucket.ID, "small.txt")
			if err != nil || got == nil {
				t.Fatalf("get current: version=%v err=%v", got, err)
			}
			if !got.InDatabase() || got.ContentID != nil || !bytes.Equal(got.InlineData, data) || got.Size != int64(len(data)) {
				t.Fatalf("version = content:%v inline:%q size:%d, want %q held in the database", got.ContentID, got.InlineData, got.Size, data)
			}
			digest := sha256.Sum256(data)
			if got.State != model.ObjectStateDatabase || got.Checksum != hex.EncodeToString(digest[:]) || got.InCache || got.InFilecoin {
				t.Fatalf("projection = state:%s checksum:%s cache:%t filecoin:%t", got.State, got.Checksum, got.InCache, got.InFilecoin)
			}
		})
	}
}

func TestObjectRepo_OverviewCountsDatabaseVersions(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "database-version-overview")
	for key, data := range map[string][]byte{"empty": nil, "small": []byte("abc")} {
		if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, newDatabaseVersion(bucket.ID, key, data)); err != nil {
			t.Fatalf("create %s: %v", key, err)
		}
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
	if got := byState[string(model.ObjectStateDatabase)]; got.Count != 2 || got.TotalSize != 3 {
		t.Fatalf("database aggregate = count:%d size:%d, want 2/3", got.Count, got.TotalSize)
	}
	if got := byState[string(model.ObjectStateCached)]; got.Count != 1 || got.TotalSize != 10 {
		t.Fatalf("cached aggregate = count:%d size:%d, want 1/10", got.Count, got.TotalSize)
	}
	if snapshot.Attention.NeedsAttention != 0 || snapshot.Attention.Unavailable != 0 {
		t.Fatalf("overview attention = %#v, want none", snapshot.Attention)
	}

	counts, err := repos.Objects.CountByState(ctx)
	if err != nil {
		t.Fatalf("CountByState: %v", err)
	}
	for _, count := range counts {
		if count.State == string(model.ObjectStateDatabase) && count.Count == 2 {
			return
		}
	}
	t.Fatalf("CountByState = %#v, want 2 database objects", counts)
}

func TestObjectRepo_RestoreComparesDatabaseVersionBytes(t *testing.T) {
	for name, tt := range map[string]struct {
		current []byte
		wantErr error
	}{
		"different bytes of the same size restore": {current: []byte("abd")},
		"identical bytes are already current":      {current: []byte("abc"), wantErr: repository.ErrAlreadyCurrent},
	} {
		t.Run(name, func(t *testing.T) {
			db := testDB(t)
			repos := repository.NewRepositories(db)
			ctx := t.Context()
			bucket := seedBucket(t, db, "database-version-restore")
			source := newDatabaseVersion(bucket.ID, "file.txt", []byte("abc"))
			if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, source); err != nil {
				t.Fatalf("create source: %v", err)
			}
			current := newDatabaseVersion(bucket.ID, "file.txt", tt.current)
			if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, current); err != nil {
				t.Fatalf("create current: %v", err)
			}

			restored := newDatabaseVersion(bucket.ID, "file.txt", []byte("abc"))
			_, err := repos.Objects.CreateRestoredVersionAndSetCurrent(ctx, restored, source.VersionID, current.VersionID)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("CreateRestoredVersionAndSetCurrent error = %v, want %v", err, tt.wantErr)
			}
			got, err := repos.Objects.GetCurrentVersionByBucketAndKey(ctx, bucket.ID, "file.txt")
			if err != nil || got == nil {
				t.Fatalf("get current: version=%v err=%v", got, err)
			}
			wantCurrent := restored.VersionID
			if tt.wantErr != nil {
				wantCurrent = current.VersionID
			}
			if got.VersionID != wantCurrent {
				t.Fatalf("current version = %s, want %s", got.VersionID, wantCurrent)
			}
		})
	}
}

func TestObjectRepo_IfChangedComparesDatabaseVersionBytes(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	bucket := seedBucket(t, db, "database-version-if-changed")
	write := func(data string) repository.ObjectVersionWriteResult {
		t.Helper()
		version := newDatabaseVersion(bucket.ID, "file.txt", []byte(data))
		version.ETag = "etag-" + data
		result, err := repos.Objects.CreateVersionAndSetCurrentIfChanged(t.Context(), version)
		if err != nil {
			t.Fatalf("CreateVersionAndSetCurrentIfChanged(%q): %v", data, err)
		}
		return result
	}

	first := write("abc")
	if repeated := write("abc"); repeated.Created || repeated.VersionID != first.VersionID {
		t.Fatalf("identical write = %+v, want the current version %s reused", repeated, first.VersionID)
	}
	if changed := write("abd"); !changed.Created || changed.VersionID == first.VersionID {
		t.Fatalf("write of different bytes = %+v, want a new version", changed)
	}
}

func TestObjectRepo_PermanentDeleteOfDatabaseVersionLeavesOthers(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "database-version-delete")
	deleted := newDatabaseVersion(bucket.ID, "deleted.txt", []byte("abc"))
	kept := newDatabaseVersion(bucket.ID, "kept.txt", []byte("abd"))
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
	if err != nil || got == nil || !bytes.Equal(got.InlineData, []byte("abd")) {
		t.Fatalf("kept version = %v err=%v, want its bytes unchanged", got, err)
	}
}

func TestObjectRepo_RejectsDatabaseVersionAtFilecoinMinimum(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := seedBucket(t, db, "database-version-limit")
	version := newDatabaseVersion(bucket.ID, "filecoin-sized.txt", bytes.Repeat([]byte("a"), int(objectlimits.MinFOCUploadSize)))

	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); !errors.Is(err, repository.ErrInvalidInput) {
		t.Fatalf("CreateVersionAndSetCurrent error = %v, want invalid input", err)
	}
	if got, err := repos.Objects.GetVersionByID(ctx, version.VersionID); err != nil || got != nil {
		t.Fatalf("rejected version = %v err=%v, want absent", got, err)
	}
}
