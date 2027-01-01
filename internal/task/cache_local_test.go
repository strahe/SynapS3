package task_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

func newLocalTestFilesystem(t *testing.T) *cache.Filesystem {
	t.Helper()
	files, err := cache.NewFilesystem(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func seedLocalCacheContent(t *testing.T, runtime handlerTestRuntime, files *cache.Filesystem, name, expected, actual string) *model.ObjectVersion {
	t.Helper()
	ctx := t.Context()
	bucket := testutil.SeedBucket(t, runtime.db, name)
	digest := sha256.Sum256([]byte(expected))
	content, err := runtime.repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: int64(len(expected)), Checksum: hex.EncodeToString(digest[:]), RequestedCopies: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	version := &model.ObjectVersion{
		VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: "object",
		ContentID: &content.ID, Size: int64(len(expected)), ETag: "etag", ContentType: "application/octet-stream",
	}
	if _, err := runtime.repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Put(ctx, name, model.ContentCacheKey(content.ID), strings.NewReader(actual), int64(len(actual))); err != nil {
		t.Fatal(err)
	}
	if err := runtime.repos.Objects.ClearContentCachePresence(ctx, content.ID); err != nil {
		t.Fatal(err)
	}
	return version
}

func completeLocalCycle(t *testing.T, runtime handlerTestRuntime, cycle int64) {
	t.Helper()
	row, _, err := runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{
		Type: model.TaskTypeCacheLocalReconcile, Input: taskengine.CycleInput{Cycle: cycle},
	})
	if err != nil {
		t.Fatal(err)
	}
	awaitTask(t, runtime, row.ID, model.TaskStatusCompleted)
}

func assertLocalPresence(t *testing.T, runtime handlerTestRuntime, contentID int64, expected bool) {
	t.Helper()
	entry, err := runtime.repos.CacheEvictions.GetCacheEntry(t.Context(), contentID)
	if err != nil || entry == nil || entry.InCache != expected {
		t.Fatalf("cache presence = %#v, err=%v, want %t", entry, err, expected)
	}
}

func TestCacheLocalRemovesOnlyInactiveMultipartFiles(t *testing.T) {
	files := newLocalTestFilesystem(t)
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
	bucket := testutil.SeedBucket(t, runtime.db, "local-multipart")
	ctx := t.Context()
	for _, upload := range []struct {
		id     string
		status model.MultipartStatus
	}{
		{"missing", ""},
		{"aborted", model.MultipartStatusAborted},
		{"completed", model.MultipartStatusCompleted},
		{"initiated", model.MultipartStatusInitiated},
		{"busy", model.MultipartStatusInitiated},
	} {
		if upload.status != "" {
			seedLocalUpload(t, runtime, bucket.ID, upload.id, upload.status)
		}
		staged, err := files.PutPartStaged(ctx, upload.id, 1, strings.NewReader("part"), 4)
		if err != nil {
			t.Fatal(err)
		}
		if err := staged.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	release, err := runtime.gate.HoldUpload(ctx, "busy")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	if got := files.UsedBytes(); got != 8 {
		t.Fatalf("UsedBytes = %d, want active and busy parts' 8 bytes", got)
	}
	for _, id := range []string{"missing", "aborted", "completed"} {
		if _, err := os.Stat(filepath.Join(files.RootDir(), ".multipart", id)); !os.IsNotExist(err) {
			t.Fatalf("inactive upload %s remains: %v", id, err)
		}
	}
	for _, id := range []string{"initiated", "busy"} {
		if _, err := os.Stat(filepath.Join(files.RootDir(), ".multipart", id, "1")); err != nil {
			t.Fatalf("active upload %s was removed: %v", id, err)
		}
	}
}

func seedLocalUpload(t *testing.T, runtime handlerTestRuntime, bucketID int64, id string, status model.MultipartStatus, parts ...model.MultipartPart) {
	t.Helper()
	if err := runtime.repos.Multiparts.Create(t.Context(), &model.MultipartUpload{
		UploadID: id, BucketID: bucketID, Key: id, Status: status,
	}); err != nil {
		t.Fatal(err)
	}
	for _, part := range parts {
		part.UploadID, part.ETag = id, "etag"
		if err := runtime.repos.Multiparts.CreatePart(t.Context(), &part); err != nil {
			t.Fatal(err)
		}
	}
}

func assertLocalUpload(t *testing.T, runtime handlerTestRuntime, id string, status model.MultipartStatus, partCount int) {
	t.Helper()
	upload, err := runtime.repos.Multiparts.GetByUploadID(t.Context(), id)
	if err != nil || upload == nil || upload.Status != status {
		t.Fatalf("upload %s = %#v, err=%v, want %s", id, upload, err, status)
	}
	parts, err := runtime.repos.Multiparts.GetParts(t.Context(), id, 0, 0)
	if err != nil || len(parts) != partCount {
		t.Fatalf("upload %s has %d parts, err=%v, want %d", id, len(parts), err, partCount)
	}
}

func newBoundTestFilesystem(t *testing.T) *cache.Filesystem {
	t.Helper()
	root := filepath.Join(t.TempDir(), "cache")
	id := uuid.NewString()
	if err := cache.WriteIdentity(root, id); err != nil {
		t.Fatal(err)
	}
	files, err := (cache.BoundDirectory{Root: root, ID: id}).Open(0)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestCacheLossWaitsForOriginalDirectory(t *testing.T) {
	ctx := t.Context()
	files := newBoundTestFilesystem(t)
	root, base := files.RootDir(), t.TempDir()
	saved := filepath.Join(base, "saved")
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
	content, _ := seedEncryptedUpload(t, runtime)
	seedLocalUpload(t, runtime, content.BucketID, "active", model.MultipartStatusInitiated, model.MultipartPart{PartNumber: 1, Size: 4})
	part, err := files.PutPartStaged(ctx, "active", 1, strings.NewReader("part"), 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := part.Commit(); err != nil {
		t.Fatal(err)
	}
	sweep, _, err := runtime.service.Enqueue(ctx, taskengine.EnqueueRequest{
		Type: model.TaskTypeCacheLocalReconcile, Input: taskengine.CycleInput{Cycle: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, _, err := runtime.service.Enqueue(ctx, taskengine.EnqueueRequest{
		Type: model.TaskTypeUploadPlan, Input: storagepipeline.UploadPlanInput{ContentID: content.ID},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(root, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"", uuid.NewString(), "damaged"} {
		if marker != "" {
			if err := os.WriteFile(filepath.Join(root, ".synaps3-cache-id"), []byte(marker), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, row := range []*model.Task{sweep, plan} {
			wakeTask(t, runtime, row.ID)
			runOneStorageTask(t, runtime, row, model.TaskStatusPending)
		}
		assertLocalUpload(t, runtime, "active", model.MultipartStatusInitiated, 1)
		assertEncryptedCacheState(t, runtime, content.ID, true, false)
	}

	if err := os.Rename(root, filepath.Join(base, "other")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(saved, root); err != nil {
		t.Fatal(err)
	}
	wakeTask(t, runtime, sweep.ID)
	runOneStorageTask(t, runtime, sweep, model.TaskStatusCompleted)
	assertLocalUpload(t, runtime, "active", model.MultipartStatusInitiated, 1)
	if ok, err := files.PartExists(ctx, "active", 1); err != nil || !ok {
		t.Fatalf("restored part exists = %t, err=%v", ok, err)
	}
	wakeTask(t, runtime, plan.ID)
	runOneStorageTask(t, runtime, plan, model.TaskStatusCancelled)
	assertEncryptedCacheState(t, runtime, content.ID, false, true)
}

type restoringFilesystem struct {
	*cache.Filesystem
	saved string
}

func (f *restoringFilesystem) hide(t *testing.T) {
	t.Helper()
	f.saved = filepath.Join(t.TempDir(), "saved")
	if err := os.Rename(f.RootDir(), f.saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(f.RootDir(), 0o700); err != nil {
		t.Fatal(err)
	}
}

func (f *restoringFilesystem) VerifyIdentity() error {
	if f.saved != "" {
		if err := os.Remove(f.RootDir()); err != nil {
			return err
		}
		if err := os.Rename(f.saved, f.RootDir()); err != nil {
			return err
		}
		f.saved = ""
	}
	return f.Filesystem.VerifyIdentity()
}

func TestCacheLossRechecksRestoredDirectory(t *testing.T) {
	t.Run("multipart", func(t *testing.T) {
		ctx := t.Context()
		files := &restoringFilesystem{Filesystem: newBoundTestFilesystem(t)}
		runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
		bucket := testutil.SeedBucket(t, runtime.db, "restored-parts")
		seedLocalUpload(t, runtime, bucket.ID, "active", model.MultipartStatusInitiated, model.MultipartPart{PartNumber: 1, Size: 4})
		part, err := files.PutPartStaged(ctx, "active", 1, strings.NewReader("part"), 4)
		if err != nil {
			t.Fatal(err)
		}
		if err := part.Commit(); err != nil {
			t.Fatal(err)
		}
		files.hide(t)
		cancel, done := runHandlerEngine(t, runtime)
		defer stopHandlerEngine(t, cancel, done)
		completeLocalCycle(t, runtime, 1)
		if ok, err := files.PartExists(ctx, "active", 1); err != nil || !ok {
			t.Errorf("restored part exists = %t, err=%v", ok, err)
		}
		assertLocalUpload(t, runtime, "active", model.MultipartStatusInitiated, 1)
	})
	t.Run("encrypted", func(t *testing.T) {
		ctx := t.Context()
		files := &restoringFilesystem{Filesystem: newBoundTestFilesystem(t)}
		runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
		content, _ := seedEncryptedUpload(t, runtime)
		seedProviderSelection(t, runtime, testOnChainID(t, 101).SDK(), testOnChainID(t, 102).SDK())
		key := model.ContentCacheKey(content.ID)
		if _, err := files.Put(ctx, "lost-encrypted", key, strings.NewReader(strings.Repeat("e", 400)), 400); err != nil {
			t.Fatal(err)
		}
		plan, _, err := runtime.service.Enqueue(ctx, taskengine.EnqueueRequest{
			Type: model.TaskTypeUploadPlan, Input: storagepipeline.UploadPlanInput{ContentID: content.ID},
		})
		if err != nil {
			t.Fatal(err)
		}
		files.hide(t)
		if got := stepTask(t, runtime, plan, 1); got.Status != model.TaskStatusCompleted {
			t.Errorf("upload after restoration = %s", describeTask(got))
		}
		if !files.Exists(ctx, "lost-encrypted", key) {
			t.Error("restored encrypted file is missing")
		}
		assertEncryptedCacheState(t, runtime, content.ID, true, false)
	})
}

func TestCacheLocalAbortsOnlyUploadsMissingAllRecordedParts(t *testing.T) {
	ctx := t.Context()
	files := newLocalTestFilesystem(t)
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
	bucket := testutil.SeedBucket(t, runtime.db, "local-lost-parts")
	parts := []model.MultipartPart{{PartNumber: 2}, {PartNumber: 5, Size: 3}}
	seedLocalUpload(t, runtime, bucket.ID, "empty", model.MultipartStatusInitiated)
	seedLocalUpload(t, runtime, bucket.ID, "completing", model.MultipartStatusCompleting, parts...)
	seedLocalUpload(t, runtime, bucket.ID, "completed", model.MultipartStatusCompleted, parts...)
	for _, id := range []string{"lost", "unrelated", "partial", "zero", "busy", "unreadable"} {
		seedLocalUpload(t, runtime, bucket.ID, id, model.MultipartStatusInitiated, parts...)
	}
	for _, file := range []struct {
		id     string
		number int
		body   string
	}{
		{"lost", 5, "abc"},
		{"unrelated", 1, "abc"},
		{"partial", 5, "abc"},
		{"zero", 2, ""},
	} {
		part, err := files.PutPartStaged(ctx, file.id, file.number, strings.NewReader(file.body), int64(len(file.body)))
		if err != nil {
			t.Fatal(err)
		}
		if err := part.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(files.RootDir(), ".multipart", "unreadable"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	release, err := runtime.gate.HoldUpload(ctx, "busy")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	assertLocalUpload(t, runtime, "busy", model.MultipartStatusInitiated, 2)
	assertLocalUpload(t, runtime, "lost", model.MultipartStatusInitiated, 2)
	assertLocalUpload(t, runtime, "unrelated", model.MultipartStatusAborted, 0)
	if _, err := os.Stat(filepath.Join(files.RootDir(), ".multipart", "unrelated")); !os.IsNotExist(err) {
		t.Fatalf("unused upload directory remains: %v", err)
	}
	release()
	if err := files.DeleteUpload(ctx, "lost"); err != nil {
		t.Fatal(err)
	}
	completeLocalCycle(t, runtime, 2)
	assertLocalUpload(t, runtime, "lost", model.MultipartStatusAborted, 0)
	assertLocalUpload(t, runtime, "busy", model.MultipartStatusAborted, 0)
	assertLocalUpload(t, runtime, "empty", model.MultipartStatusInitiated, 0)
	for _, id := range []string{"partial", "zero", "unreadable"} {
		assertLocalUpload(t, runtime, id, model.MultipartStatusInitiated, 2)
	}
	assertLocalUpload(t, runtime, "completing", model.MultipartStatusCompleting, 2)
	assertLocalUpload(t, runtime, "completed", model.MultipartStatusCompleted, 2)
}

func TestCacheLocalRechecksUploadsChangedAfterListing(t *testing.T) {
	files := &testutil.MockCache{}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
	bucket := testutil.SeedBucket(t, runtime.db, "local-upload-race")
	for _, id := range []string{"a-first", "completed", "new-part", "z-lost"} {
		seedLocalUpload(t, runtime, bucket.ID, id, model.MultipartStatusInitiated, model.MultipartPart{PartNumber: 1})
	}
	for i := range 200 {
		seedLocalUpload(t, runtime, bucket.ID, "present-"+strconv.Itoa(i), model.MultipartStatusInitiated, model.MultipartPart{PartNumber: 1})
	}
	files.PartExistsFunc = func(ctx context.Context, id string, number int) (bool, error) {
		if id == "a-first" {
			if err := runtime.repos.Multiparts.SetStatus(ctx, "completed", model.MultipartStatusInitiated, model.MultipartStatusCompleted); err != nil {
				t.Error(err)
			}
			if err := runtime.repos.Multiparts.CreatePart(ctx, &model.MultipartPart{
				UploadID: "new-part", PartNumber: 2, ETag: "etag",
			}); err != nil {
				t.Error(err)
			}
			return true, nil
		}
		if release, held := runtime.gate.TryHoldUpload(id); held {
			release()
			t.Errorf("checking %s without the upload gate", id)
		}
		return strings.HasPrefix(id, "present-") || (id == "new-part" && number == 2), nil
	}
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	assertLocalUpload(t, runtime, "completed", model.MultipartStatusCompleted, 1)
	assertLocalUpload(t, runtime, "new-part", model.MultipartStatusInitiated, 2)
	assertLocalUpload(t, runtime, "z-lost", model.MultipartStatusAborted, 0)
}

func TestCacheLocalRollsBackAbortWhenDeletingPartsFails(t *testing.T) {
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: newLocalTestFilesystem(t)})
	bucket := testutil.SeedBucket(t, runtime.db, "local-abort-retry")
	seedLocalUpload(t, runtime, bucket.ID, "lost", model.MultipartStatusInitiated, model.MultipartPart{PartNumber: 1})
	row, _, err := runtime.service.Enqueue(t.Context(), taskengine.EnqueueRequest{
		Type: model.TaskTypeCacheLocalReconcile, Input: taskengine.CycleInput{Cycle: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	restore := testutil.FailWrites(t, runtime.db, "multipart_parts", "DELETE", "", "injected part deletion failure")
	retry := stepTask(t, runtime, row, 1)
	restore()
	if retry.Status != model.TaskStatusPending || retry.RetryCount != 1 {
		t.Fatalf("abort after part deletion failure: %s", describeTask(retry))
	}
	assertLocalUpload(t, runtime, "lost", model.MultipartStatusInitiated, 1)
	wakeTask(t, runtime, row.ID)
	if got := stepTask(t, runtime, row, 1); got.Status != model.TaskStatusCompleted {
		t.Fatalf("abort recovery: %s", describeTask(got))
	}
	assertLocalUpload(t, runtime, "lost", model.MultipartStatusAborted, 0)
}

func TestCacheLocalRestoresVerifiedFilesAndContinuesPastQuarantineFailure(t *testing.T) {
	files := newLocalTestFilesystem(t)
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
	blocked := seedLocalCacheContent(t, runtime, files, "a-local-blocked", "good", "evil")
	corrupt := seedLocalCacheContent(t, runtime, files, "b-local-corrupt", "good", "evil")
	valid := seedLocalCacheContent(t, runtime, files, "c-local-valid", "good", "good")
	blockedTarget := filepath.Join(files.RootDir(), "a-local-blocked", ".quarantine", strconv.FormatInt(*blocked.ContentID, 10))
	if err := os.MkdirAll(blockedTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	assertLocalPresence(t, runtime, *blocked.ContentID, false)
	assertLocalPresence(t, runtime, *corrupt.ContentID, false)
	assertLocalPresence(t, runtime, *valid.ContentID, true)
	if files.UsedBytes() != 12 {
		t.Fatalf("quarantine changed UsedBytes to %d, want 12", files.UsedBytes())
	}
	if _, err := os.Stat(filepath.Join(files.RootDir(), "b-local-corrupt", model.ContentCacheKey(*corrupt.ContentID))); !os.IsNotExist(err) {
		t.Fatalf("corrupt content is still readable: %v", err)
	}
	if _, err := os.Stat(filepath.Join(files.RootDir(), "b-local-corrupt", ".quarantine", strconv.FormatInt(*corrupt.ContentID, 10))); err != nil {
		t.Fatalf("undurable quarantine was removed: %v", err)
	}
}

func TestCacheLocalAfterUploadRestorationReleasesCapacity(t *testing.T) {
	files := newLocalTestFilesystem(t)
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files, policy: cache.EvictionPolicyAfterUpload})
	version := seedStoredCacheObject(t, runtime, 4, time.Now())
	bucket, err := runtime.repos.Buckets.GetByID(t.Context(), version.BucketID)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("good"))
	if _, err := runtime.db.NewUpdate().Model((*model.StorageContent)(nil)).Set("checksum = ?", hex.EncodeToString(digest[:])).
		Where("id = ?", *version.ContentID).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Put(t.Context(), bucket.Name, model.ContentCacheKey(*version.ContentID), strings.NewReader("good"), 4); err != nil {
		t.Fatal(err)
	}
	if err := runtime.repos.Objects.ClearContentCachePresence(t.Context(), *version.ContentID); err != nil {
		t.Fatal(err)
	}
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	eviction, err := runtime.repos.Tasks.GetByIdentity(t.Context(), model.TaskTypeCacheEvict, model.TaskSubjectStorageContent, strconv.FormatInt(*version.ContentID, 10), 1)
	if err != nil || eviction == nil {
		t.Fatalf("restored content has no eviction: %#v, err=%v", eviction, err)
	}
	awaitTask(t, runtime, eviction.ID, model.TaskStatusCompleted)
	assertLocalPresence(t, runtime, *version.ContentID, false)
	if files.UsedBytes() != 0 {
		t.Fatalf("UsedBytes after restored content eviction = %d", files.UsedBytes())
	}
}

type localReadObserver struct {
	*cache.Filesystem
	once  sync.Once
	onGet func()
}

func (f *localReadObserver) Get(ctx context.Context, bucket, key string) (io.ReadCloser, *cache.ObjectInfo, error) {
	body, info, err := f.Filesystem.Get(ctx, bucket, key)
	if err == nil {
		f.once.Do(f.onGet)
	}
	return body, info, err
}

func TestCacheLocalIsolationClearsPresenceWrittenDuringVerification(t *testing.T) {
	files := newLocalTestFilesystem(t)
	observed := &localReadObserver{Filesystem: files}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: observed})
	version := seedLocalCacheContent(t, runtime, files, "local-read-race", "good", "evil")
	observed.onGet = func() {
		if err := runtime.tracker.RecordCommit(t.Context(), *version.ContentID, nil); err != nil {
			t.Error(err)
		}
	}
	cancel, done := runHandlerEngine(t, runtime)
	defer stopHandlerEngine(t, cancel, done)
	completeLocalCycle(t, runtime, 1)
	assertLocalPresence(t, runtime, *version.ContentID, false)
}

func TestCacheLocalCompensationHandlesPendingPresenceAndRecreatedFiles(t *testing.T) {
	for _, tc := range []struct {
		name      string
		resident  bool
		recreated bool
	}{
		{name: "already absent"},
		{name: "recorded resident", resident: true},
		{name: "recreated", resident: true, recreated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := newLocalTestFilesystem(t)
			runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: files})
			version := seedLocalCacheContent(t, runtime, files, "local-compensation", "good", "evil")
			contentID := *version.ContentID
			if err := files.Quarantine(t.Context(), "local-compensation", contentID); err != nil {
				t.Fatal(err)
			}
			if tc.resident {
				if err := runtime.repos.Objects.RecordContentCacheCommit(t.Context(), contentID, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			if tc.recreated {
				if _, err := files.Put(t.Context(), "local-compensation", model.ContentCacheKey(contentID), strings.NewReader("good"), 4); err != nil {
					t.Fatal(err)
				}
			}
			restore := testutil.FailWrites(t, runtime.db, "object_cache", "INSERT", "NEW.in_cache = true", "injected presence write failure")
			err := runtime.tracker.RecordCommit(t.Context(), contentID, nil)
			restore()
			if err == nil {
				t.Fatal("presence write fault did not leave a pending Tracker commit")
			}
			cancel, done := runHandlerEngine(t, runtime)
			defer stopHandlerEngine(t, cancel, done)
			completeLocalCycle(t, runtime, 1)
			release, err := runtime.gate.HoldRead(t.Context(), model.ContentCacheKey(contentID))
			if err != nil {
				t.Fatal(err)
			}
			err = runtime.tracker.FlushWhileGuarded(t.Context(), contentID)
			release()
			if err != nil {
				t.Fatal(err)
			}
			assertLocalPresence(t, runtime, contentID, tc.recreated)
		})
	}
}
