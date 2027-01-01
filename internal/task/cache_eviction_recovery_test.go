package task_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheeviction"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

func TestCacheEvictionRecoversUnrecordedDeletionOfLastFile(t *testing.T) {
	for _, policy := range []cache.EvictionPolicy{cache.EvictionPolicyLRU, cache.EvictionPolicyAfterUpload} {
		t.Run(string(policy), func(t *testing.T) {
			ctx := t.Context()
			runtime, row, contentID, bucket := seedFileEviction(t, policy, 10)
			restore := testutil.FailWrites(t, runtime.db, "object_cache", "UPDATE OF in_cache", "NOT NEW.in_cache", "injected deletion record failure")
			retry := stepTask(t, runtime, row, 1)
			restore()
			if retry.Status != model.TaskStatusPending || retry.ResumeMode != model.TaskResumeModeRecover || retry.RetryCount != 1 {
				t.Fatalf("eviction after record failure: %s", describeTask(retry))
			}
			if runtime.cache.Exists(ctx, bucket, model.ContentCacheKey(contentID)) || runtime.cache.UsedBytes() != 0 {
				t.Fatal("the last file was not removed")
			}
			before, err := runtime.repos.CacheEvictions.GetCacheEntry(ctx, contentID)
			if err != nil || before == nil || !before.InCache || before.CacheActiveTaskID == nil || *before.CacheActiveTaskID != row.ID {
				t.Fatalf("cache after rollback = %#v, err=%v", before, err)
			}

			wakeTask(t, runtime, row.ID)
			if got := stepTask(t, runtime, row, 1); got.Status != model.TaskStatusCompleted {
				t.Fatalf("eviction recovery: %s", describeTask(got))
			}
			after, err := runtime.repos.CacheEvictions.GetCacheEntry(ctx, contentID)
			if err != nil || after == nil || after.InCache || after.CacheActiveTaskID != nil || after.CachePresenceGeneration != before.CachePresenceGeneration+1 {
				t.Fatalf("cache after recovery = %#v, err=%v", after, err)
			}
		})
	}
}

func TestCacheEvictionRecoveryDefersLRUTargetCheckForExistingFile(t *testing.T) {
	ctx := t.Context()
	runtime, row, contentID, bucket := seedFileEviction(t, cache.EvictionPolicyLRU, 4)
	if _, err := runtime.db.NewUpdate().Model((*model.Task)(nil)).
		Set("resume_mode = ?", model.TaskResumeModeRecover).Where("id = ?", row.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	observed := stepTask(t, runtime, row, 1)
	if observed.Status != model.TaskStatusPending || observed.ResumeMode != model.TaskResumeModeExecute {
		t.Fatalf("existing file during recovery: %s", describeTask(observed))
	}
	wakeTask(t, runtime, row.ID)
	if got := stepTask(t, runtime, row, 1); got.Status != model.TaskStatusCancelled {
		t.Fatalf("eviction below target: %s", describeTask(got))
	}
	entry, err := runtime.repos.CacheEvictions.GetCacheEntry(ctx, contentID)
	if err != nil || entry == nil || !entry.InCache || entry.CacheActiveTaskID != nil || !runtime.cache.Exists(ctx, bucket, model.ContentCacheKey(contentID)) {
		t.Fatalf("cache after cancellation = %#v, err=%v", entry, err)
	}
}

func seedFileEviction(t *testing.T, policy cache.EvictionPolicy, size int64) (handlerTestRuntime, *model.Task, int64, string) {
	t.Helper()
	ctx := t.Context()
	fs, err := cache.NewFilesystem(t.TempDir(), 10)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newHandlerTestRuntime(t, handlerRuntimeOptions{cache: fs, policy: policy, maxBytes: 10, highPercent: 90, lowPercent: 50})
	version := seedStoredCacheObject(t, runtime, size, time.Now().Add(-time.Hour))
	bucket, err := runtime.repos.Buckets.GetByID(ctx, version.BucketID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Put(ctx, bucket.Name, version.CacheKey(), bytes.NewReader(make([]byte, size)), size); err != nil {
		t.Fatal(err)
	}
	contentID := *version.ContentID
	generation, err := runtime.repos.CacheEvictions.NextEvictionGeneration(ctx, contentID)
	if err != nil {
		t.Fatal(err)
	}
	input := cacheeviction.EvictInput{ContentID: contentID, Generation: generation}
	if policy == cache.EvictionPolicyLRU {
		input.AccessedAt = version.CacheAccessedAt
	}
	row, _, err := runtime.service.EnqueueTx(ctx, taskengine.EnqueueRequest{
		Type: model.TaskTypeCacheEvict, Input: input,
	}, func(ctx context.Context, repos *repository.Repositories, row *model.Task, _ bool) error {
		return repos.CacheEvictions.BindEvictionTask(ctx, contentID, generation, row.ID)
	})
	if err != nil {
		t.Fatal(err)
	}
	return runtime, row, contentID, bucket.Name
}
