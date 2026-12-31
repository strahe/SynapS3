package objectreader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/storage"
	"github.com/uptrace/bun"
)

func newTestReader(
	repos *repository.Repositories,
	c cache.Cache,
	storageClient synapse.StorageClient,
	logger *slog.Logger,
) *Reader {
	gate := cacheaccess.NewGate()
	tracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
	return New(
		repos,
		c,
		storageClient,
		gate,
		tracker,
		"",
		testutil.ObjectCrypt(),
		logger,
	)
}

func TestOpenUsesProviderFallbackAndRehydratesCache(t *testing.T) {
	for _, tc := range []struct {
		policy    cache.EvictionPolicy
		rehydrate bool
	}{
		{cache.EvictionPolicyLRU, true},
		{cache.EvictionPolicyAfterUpload, false},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			var rehydrated []byte
			putCalls := 0
			mc := &testutil.MockCache{
				GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
					return nil, nil, os.ErrNotExist
				},
				PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
					putCalls++
					data, err := io.ReadAll(r)
					if err != nil {
						t.Fatalf("reading rehydrate body: %v", err)
					}
					rehydrated = data
					return &cache.ObjectInfo{Path: "/cache/remote.txt", Size: int64(len(data)), ETag: "etag", Checksum: "checksum"}, nil
				},
			}
			db := testutil.NewTestDB(t)
			repos := repository.NewRepositories(db)
			ctx := context.Background()
			bucket := &model.Bucket{Name: "reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
			if err := repos.Buckets.Create(ctx, bucket); err != nil {
				t.Fatalf("Buckets.Create: %v", err)
			}
			pieceCID := buildTestCID(t)
			version := &model.ObjectVersion{
				VersionID:   "01J0000000000000000000OR01",
				BucketID:    bucket.ID,
				Key:         "remote.txt",
				Size:        6,
				ETag:        "object-etag",
				Checksum:    "object-checksum",
				ContentType: "text/plain",
			}
			_, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version))
			if err != nil {
				t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
			}
			acceptReaderVersionUpload(t, db, repos, version.VersionID, pieceCID, "https://provider.example/piece")
			previousAccess := time.Now().Add(-24 * time.Hour)
			if err := repos.Objects.RecordContentCacheAccess(ctx, *version.ContentID, previousAccess); err != nil {
				t.Fatalf("RecordContentCacheAccess before rehydrate: %v", err)
			}

			storageClient := &testutil.MockStorageClient{
				DownloadFunc: func(_ context.Context, _ cid.Cid, opts *storage.DownloadOptions) (io.ReadCloser, error) {
					if opts == nil || opts.URL != "https://provider.example/piece" {
						t.Fatalf("DownloadOptions = %#v, want retrieval URL", opts)
					}
					return io.NopCloser(bytes.NewReader([]byte("remote"))), nil
				},
			}
			tracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
			reader := New(repos, mc, storageClient, cacheaccess.NewGate(), tracker, tc.policy, nil, slog.Default())

			got, err := reader.Open(ctx, "reader-bucket", "remote.txt", S3Visibility)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			body, err := io.ReadAll(got.Body)
			closeErr := got.Body.Close()
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if closeErr != nil {
				t.Fatalf("Body.Close: %v", closeErr)
			}

			if string(body) != "remote" {
				t.Fatalf("body = %q, want remote", string(body))
			}
			if got.Source != SourceProvider {
				t.Fatalf("source = %q, want %q", got.Source, SourceProvider)
			}
			if got.ContentType != "text/plain" || got.ETag != "object-etag" || got.Size != 6 {
				t.Fatalf("metadata = %#v", got)
			}
			dbVersion, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
			if err != nil || dbVersion == nil {
				t.Fatalf("version after read: version=%v err=%v", dbVersion, err)
			}
			if !tc.rehydrate {
				if putCalls != 0 || dbVersion.InCache {
					t.Fatalf("cache writes = %d, in_cache = %t; want the cold read left out of the cache", putCalls, dbVersion.InCache)
				}
				return
			}
			if string(rehydrated) != "remote" {
				t.Fatalf("rehydrated = %q, want remote", string(rehydrated))
			}
			if !dbVersion.InCache {
				t.Fatal("version in_cache = false, want true after successful rehydrate")
			}
			if dbVersion.CacheAccessedAt == nil || !dbVersion.CacheAccessedAt.After(previousAccess) {
				t.Fatalf("cache_accessed_at = %v, want refreshed after %v", dbVersion.CacheAccessedAt, previousAccess)
			}
		})
	}
}

func TestOpenVersionForCopyUsesProviderWithoutRehydratingSourceCache(t *testing.T) {
	putCalls := 0
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, _ io.Reader, _ int64) (*cache.ObjectInfo, error) {
			putCalls++
			return nil, errors.New("unexpected source cache rehydration")
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "copy-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	pieceCID := buildTestCID(t)
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR09",
		BucketID:    bucket.ID,
		Key:         "remote.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	acceptReaderVersionUpload(t, db, repos, version.VersionID, pieceCID, "https://provider.example/copy")
	if err := repos.Objects.SetVersionCachePresence(ctx, version.VersionID, false); err != nil {
		t.Fatalf("SetVersionCachePresence: %v", err)
	}

	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("remote"))), nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())

	got, err := reader.OpenVersionForCopy(ctx, bucket.Name, version.Key, version.VersionID, S3Visibility)
	if err != nil {
		t.Fatalf("OpenVersionForCopy: %v", err)
	}
	body, readErr := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	if readErr != nil {
		t.Fatalf("ReadAll: %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("Body.Close: %v", closeErr)
	}
	if string(body) != "remote" {
		t.Fatalf("body = %q, want remote", string(body))
	}
	if putCalls != 0 {
		t.Fatalf("source cache Put calls = %d, want 0", putCalls)
	}
	dbVersion, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || dbVersion == nil {
		t.Fatalf("version after copy read: version=%v err=%v", dbVersion, err)
	}
	if dbVersion.InCache {
		t.Fatal("source version in_cache = true, want false")
	}
}

func TestOpenReplicatingVersionUsesPrimaryCopyOnly(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
			data, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("reading rehydrate body: %v", err)
			}
			return &cache.ObjectInfo{Path: "/cache/replicating.txt", Size: int64(len(data)), ETag: "etag", Checksum: "checksum"}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "replicating-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 3, MinimumDurableCopies: 3}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	pieceCID := buildTestCID(t)
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR05",
		BucketID:    bucket.ID,
		Key:         "replicating.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	contentID := bindReaderPrimaryCommittedUpload(t, db, repos, version.VersionID, pieceCID, "https://primary.example/piece")
	testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
		ContentID:    contentID,
		CopyIndex:    1,
		PieceCID:     pieceCID,
		PieceID:      onChainIDPtr(t, "2"),
		RetrievalURL: "https://secondary.example/piece",
	})

	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, opts *storage.DownloadOptions) (io.ReadCloser, error) {
			if opts == nil || opts.URL != "https://primary.example/piece" {
				t.Fatalf("DownloadOptions = %#v, want primary retrieval URL", opts)
			}
			return io.NopCloser(bytes.NewReader([]byte("remote"))), nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())

	got, err := reader.Open(ctx, bucket.Name, "replicating.txt", S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	body, err := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if closeErr != nil {
		t.Fatalf("Body.Close: %v", closeErr)
	}
	if string(body) != "remote" {
		t.Fatalf("body = %q, want remote", string(body))
	}
}

func TestOpenCacheHitCoalescesAccessPersistenceWithoutLifecyclePresenceWrite(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader([]byte("cached"))), &cache.ObjectInfo{Size: 6}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "cache-hit-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR08",
		BucketID:    bucket.ID,
		Key:         "cached.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	objects := &countingObjectRepo{ObjectRepository: repos.Objects}
	repos.Objects = objects

	reader := newTestReader(repos, mc, nil, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = got.Body.Close()
	if objects.cachePresenceWrites != 0 {
		t.Fatalf("cache presence writes after Open cache hit = %d, want 0", objects.cachePresenceWrites)
	}
	if objects.cacheAccessWrites != 1 {
		t.Fatalf("cache access writes after Open cache hit = %d, want 1", objects.cacheAccessWrites)
	}

	got, err = reader.OpenVersion(ctx, bucket.Name, version.Key, version.VersionID, S3Visibility)
	if err != nil {
		t.Fatalf("OpenVersion: %v", err)
	}
	_ = got.Body.Close()
	if objects.cachePresenceWrites != 0 {
		t.Fatalf("cache presence writes after OpenVersion cache hit = %d, want 0", objects.cachePresenceWrites)
	}
	if objects.cacheAccessWrites != 1 {
		t.Fatalf("cache access writes after OpenVersion cache hit = %d, want 1 coalesced write", objects.cacheAccessWrites)
	}
}

type countingObjectRepo struct {
	repository.ObjectRepository

	cachePresenceWrites int
	cacheAccessWrites   int
	cacheCommitWrites   int
	cacheAccessErr      error
}

func (r *countingObjectRepo) SetVersionCachePresence(ctx context.Context, versionID string, inCache bool) error {
	r.cachePresenceWrites++
	return r.ObjectRepository.SetVersionCachePresence(ctx, versionID, inCache)
}

func (r *countingObjectRepo) RecordContentCacheAccess(ctx context.Context, contentID int64, accessedAt time.Time) error {
	r.cacheAccessWrites++
	if r.cacheAccessErr != nil {
		return r.cacheAccessErr
	}
	return r.ObjectRepository.RecordContentCacheAccess(ctx, contentID, accessedAt)
}

func (r *countingObjectRepo) RecordContentCacheCommit(ctx context.Context, contentID int64, accessedAt time.Time) error {
	r.cacheAccessWrites++
	r.cacheCommitWrites++
	if r.cacheAccessErr != nil {
		return r.cacheAccessErr
	}
	return r.ObjectRepository.RecordContentCacheCommit(ctx, contentID, accessedAt)
}

func TestOpenCacheHitReconcilesStaleAbsentPresence(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader([]byte("cached"))), &cache.ObjectInfo{Size: 6}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "cache-presence-reconcile-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR11",
		BucketID:    bucket.ID,
		Key:         "cached.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	if err := repos.Objects.SetVersionCachePresence(ctx, version.VersionID, false); err != nil {
		t.Fatalf("SetVersionCachePresence(false): %v", err)
	}
	objects := &countingObjectRepo{ObjectRepository: repos.Objects}
	repos.Objects = objects

	reader := newTestReader(repos, mc, nil, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = got.Body.Close()
	if objects.cacheCommitWrites != 1 {
		t.Fatalf("cache commit writes = %d, want 1", objects.cacheCommitWrites)
	}
	stored, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || stored == nil {
		t.Fatalf("GetVersionByID: version=%v err=%v", stored, err)
	}
	if !stored.InCache {
		t.Fatal("in_cache = false after successful cache open reconciliation")
	}
}

func TestOpenCacheHitIgnoresCacheAccessPersistenceFailure(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader([]byte("cached"))), &cache.ObjectInfo{Size: 6}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "cache-access-failure-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR10",
		BucketID:    bucket.ID,
		Key:         "cached.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	objects := &countingObjectRepo{
		ObjectRepository: repos.Objects,
		cacheAccessErr:   errors.New("database unavailable"),
	}
	repos.Objects = objects

	reader := newTestReader(repos, mc, nil, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	body, readErr := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("cache hit body errors: read=%v close=%v", readErr, closeErr)
	}
	if string(body) != "cached" {
		t.Fatalf("body = %q, want cached", body)
	}
	if objects.cacheAccessWrites != 1 {
		t.Fatalf("cache access writes = %d, want 1", objects.cacheAccessWrites)
	}
}

func TestOpenCacheMissMarksCacheLocationAbsent(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "cache-miss-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR06",
		BucketID:    bucket.ID,
		Key:         "missing-cache.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}

	reader := newTestReader(repos, mc, nil, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err == nil {
		_ = got.Body.Close()
		t.Fatal("Open succeeded, want missing cache error")
	}
	if !errors.Is(err, ErrContentUnavailable) || !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("Open error = %v, want unavailable content after cache miss", err)
	}

	dbVersion, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || dbVersion == nil {
		t.Fatalf("version after cache miss: version=%v err=%v", dbVersion, err)
	}
	if dbVersion.InCache {
		t.Fatal("version in_cache = true, want false after confirmed cache miss")
	}
}

func TestOpenCacheMissDoesNotOverwriteConcurrentCommitPresence(t *testing.T) {
	firstGetStarted := make(chan struct{})
	allowFirstGetToReturn := make(chan struct{})
	var present atomic.Bool
	var getCalls atomic.Int64
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			if getCalls.Add(1) == 1 {
				close(firstGetStarted)
				<-allowFirstGetToReturn
				return nil, nil, os.ErrNotExist
			}
			if present.Load() {
				return io.NopCloser(bytes.NewReader([]byte("cached"))), &cache.ObjectInfo{Size: 6}, nil
			}
			return nil, nil, os.ErrNotExist
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := &model.Bucket{Name: "cache-miss-commit-race-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR12",
		BucketID:    bucket.ID,
		Key:         "concurrent-cache.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}

	gate := cacheaccess.NewGate()
	tracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
	reader := New(repos, mc, nil, gate, tracker, "", nil, slog.Default())
	openDone := make(chan error, 1)
	go func() {
		result, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
		if result != nil && result.Body != nil {
			_ = result.Body.Close()
		}
		openDone <- err
	}()

	<-firstGetStarted
	commitErr := gate.Commit(ctx, version.CacheKey(), func() error {
		present.Store(true)
		return repos.Objects.RecordContentCacheCommit(ctx, *version.ContentID, time.Now())
	})
	close(allowFirstGetToReturn)
	if commitErr != nil {
		t.Fatalf("commit cache presence: %v", commitErr)
	}
	if err := <-openDone; !errors.Is(err, ErrContentUnavailable) {
		t.Fatalf("Open error = %v, want ErrContentUnavailable after provider fallback", err)
	}
	if getCalls.Load() != 2 {
		t.Fatalf("cache get calls = %d, want initial miss plus guarded recheck", getCalls.Load())
	}
	stored, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || stored == nil {
		t.Fatalf("version after cache commit race: version=%v err=%v", stored, err)
	}
	if !stored.InCache {
		t.Fatal("concurrent cache commit was overwritten by stale miss")
	}
}

func TestOpenRehydrateFailureDoesNotMarkCacheLocationPresent(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
			_, _ = io.Copy(io.Discard, r)
			return nil, errors.New("cache full")
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "rehydrate-fail-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	pieceCID := buildTestCID(t)
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR07",
		BucketID:    bucket.ID,
		Key:         "remote.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	acceptReaderVersionUpload(t, db, repos, version.VersionID, pieceCID, "https://provider.example/piece")
	if err := repos.Objects.SetVersionCachePresence(ctx, version.VersionID, false); err != nil {
		t.Fatalf("SetVersionCachePresence: %v", err)
	}

	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("remote"))), nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_, readErr := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	if readErr != nil {
		t.Fatalf("ReadAll: %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("Body.Close: %v", closeErr)
	}

	dbVersion, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || dbVersion == nil {
		t.Fatalf("version after failed rehydrate: version=%v err=%v", dbVersion, err)
	}
	if dbVersion.InCache {
		t.Fatal("version in_cache = true, want false when rehydrate fails")
	}
}

// verifiedPieceBody reports piece verification the way the SDK does: every
// byte arrives without an error and the verdict comes from the Read after them.
type verifiedPieceBody struct {
	chunks  [][]byte
	verdict error
}

func (b *verifiedPieceBody) Read(p []byte) (int, error) {
	if len(b.chunks) == 0 {
		return 0, b.verdict
	}
	n := copy(p, b.chunks[0])
	b.chunks[0] = b.chunks[0][n:]
	if len(b.chunks[0]) == 0 {
		b.chunks = b.chunks[1:]
	}
	return n, nil
}

func (*verifiedPieceBody) Close() error { return nil }

func TestOpenWithholdsProviderBytesUntilPieceVerification(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
			if _, err := io.Copy(io.Discard, r); err != nil {
				return nil, err
			}
			return &cache.ObjectInfo{Size: 6}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "verify-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR11",
		BucketID:    bucket.ID,
		Key:         "remote.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	acceptReaderVersionUpload(t, db, repos, version.VersionID, buildTestCID(t), "https://provider.example/piece")

	mismatch := errors.New("piece CID mismatch")
	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
			return &verifiedPieceBody{chunks: [][]byte{[]byte("rem"), []byte("ote")}, verdict: mismatch}, nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())
	got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	delivered, readErr := io.ReadAll(got.Body)
	if closeErr := got.Body.Close(); closeErr != nil {
		t.Fatalf("Body.Close: %v", closeErr)
	}
	if !errors.Is(readErr, mismatch) || string(delivered) != "rem" {
		t.Fatalf("read = %q, %v; want the final bytes withheld and %v", delivered, readErr, mismatch)
	}
	dbVersion, err := repos.Objects.GetVersionByID(ctx, version.VersionID)
	if err != nil || dbVersion == nil {
		t.Fatalf("version after failed verification: version=%v err=%v", dbVersion, err)
	}
	if dbVersion.InCache {
		t.Fatal("version in_cache = true, want false when piece verification fails")
	}
}

func TestOpenReportsUnavailableReplacementAfterProviderDownload(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
			data, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("reading rehydrate body: %v", err)
			}
			return &cache.ObjectInfo{Path: "/cache/deleted.txt", Size: int64(len(data)), ETag: "etag", Checksum: "checksum"}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "deleted-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	pieceCID := buildTestCID(t)
	version := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR02",
		BucketID:    bucket.ID,
		Key:         "changed.txt",
		Size:        6,
		ETag:        "object-etag",
		Checksum:    "object-checksum",
		ContentType: "text/plain",
	}
	_, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, version))
	if err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	acceptReaderVersionUpload(t, db, repos, version.VersionID, pieceCID, "https://provider.example/deleted")

	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
			replacement := &model.ObjectVersion{
				VersionID:   "01J0000000000000000000OR03",
				BucketID:    bucket.ID,
				Key:         "changed.txt",
				Size:        3,
				ETag:        "new-etag",
				Checksum:    "new-checksum",
				ContentType: "text/plain",
			}
			if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, replacement)); err != nil {
				t.Fatalf("Objects.CreateVersionAndSetCurrent replacement: %v", err)
			}
			return io.NopCloser(bytes.NewReader([]byte("remote"))), nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())

	got, err := reader.Open(ctx, bucket.Name, "changed.txt", S3Visibility)
	if err == nil {
		_ = got.Body.Close()
		t.Fatal("Open returned the superseded object")
	}
	if !errors.Is(err, ErrContentUnavailable) {
		t.Fatalf("Open error = %v, want ErrContentUnavailable", err)
	}
}

func TestOpenVersionDoesNotRestartWhenCurrentVersionChanges(t *testing.T) {
	mc := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
		PutFunc: func(_ context.Context, _, _ string, r io.Reader, _ int64) (*cache.ObjectInfo, error) {
			data, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("reading rehydrate body: %v", err)
			}
			return &cache.ObjectInfo{Path: "/cache/version.txt", Size: int64(len(data)), ETag: "etag", Checksum: "checksum"}, nil
		},
	}
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "version-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	pieceCID := buildTestCID(t)
	oldVersion := &model.ObjectVersion{
		VersionID:   "01J0000000000000000000OR04",
		BucketID:    bucket.ID,
		Key:         "changed.txt",
		Size:        3,
		ETag:        "old-etag",
		Checksum:    "old-checksum",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, oldVersion)); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent old: %v", err)
	}
	acceptReaderVersionUpload(t, db, repos, oldVersion.VersionID, pieceCID, "https://provider.example/old")

	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(_ context.Context, _ cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
			replacement := &model.ObjectVersion{
				VersionID:   "01J0000000000000000000OR05",
				BucketID:    bucket.ID,
				Key:         "changed.txt",
				Size:        3,
				ETag:        "new-etag",
				Checksum:    "new-checksum",
				ContentType: "text/plain",
			}
			if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, withReaderContent(t, repos, replacement)); err != nil {
				t.Fatalf("Objects.CreateVersionAndSetCurrent replacement: %v", err)
			}
			return io.NopCloser(bytes.NewReader([]byte("old"))), nil
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())

	got, err := reader.OpenVersion(ctx, bucket.Name, "changed.txt", oldVersion.VersionID, S3Visibility)
	if err != nil {
		t.Fatalf("OpenVersion: %v", err)
	}
	body, err := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if closeErr != nil {
		t.Fatalf("Body.Close: %v", closeErr)
	}
	if string(body) != "old" {
		t.Fatalf("body = %q, want explicitly requested old version", string(body))
	}
	if got.VersionID != oldVersion.VersionID {
		t.Fatalf("VersionID = %s, want %s", got.VersionID, oldVersion.VersionID)
	}
}

// withReaderContent gives a seeded version the content identity it now requires,
// freezing the bucket's durability policy the way production ingest does.
func withReaderContent(t *testing.T, repos *repository.Repositories, version *model.ObjectVersion) *model.ObjectVersion {
	t.Helper()
	if version.IsDeleteMarker || version.ContentID != nil {
		return version
	}
	checksum := version.Checksum
	if checksum == "" {
		checksum = "checksum-" + version.VersionID
	}
	requestedCopies := 1
	if bucket, err := repos.Buckets.GetByID(t.Context(), version.BucketID); err != nil {
		t.Fatalf("load bucket %d: %v", version.BucketID, err)
	} else if bucket != nil {
		requestedCopies = bucket.DefaultCopies
	}
	content, err := repos.Contents.EnsureContent(t.Context(), repository.EnsureContentInput{
		BucketID:        version.BucketID,
		ContentSize:     version.Size,
		Checksum:        testutil.StorageChecksum(checksum),
		RequestedCopies: requestedCopies,
	})
	if err != nil {
		t.Fatalf("EnsureContent for %s: %v", version.VersionID, err)
	}
	version.ContentID = &content.ID
	return version
}

// readerContentForVersion returns the content a seeded version points at, so
// upload seeding attaches copies to it instead of minting a second identity.
func readerContentForVersion(t *testing.T, repos *repository.Repositories, version *model.ObjectVersion) *model.StorageContent {
	t.Helper()
	if version.ContentID == nil {
		t.Fatalf("version %s has no content", version.VersionID)
	}
	content, err := repos.Contents.GetByID(context.Background(), *version.ContentID)
	if err != nil || content == nil {
		t.Fatalf("get content %d: content=%v err=%v", *version.ContentID, content, err)
	}
	return content
}

func acceptReaderVersionUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string, pieceCID string, retrievalURL string) {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for upload accept: version=%v err=%v", version, err)
	}
	providerID := onChainID(t, "101")
	dataSetID := onChainID(t, "1001")
	pieceID := onChainIDPtr(t, "1")
	upload := readerContentForVersion(t, repos, version)
	binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID:           version.BucketID,
		ProviderID:         providerID,
		CopyIndex:          0,
		CreatedByContentID: upload.ID,
	})
	if err != nil {
		t.Fatalf("ensure dataset binding: %v", err)
	}
	if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: binding.ID, DataSetID: dataSetID}); err != nil {
		t.Fatalf("mark dataset ready: %v", err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{{
		StorageDataSetID: binding.ID,
		CopyIndex:        0,
		TransferMethod:   model.StorageCopyTransferMethodIngress,
		ProviderID:       providerID,
	}}); err != nil {
		t.Fatalf("create upload copy: %v", err)
	}
	testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
		ContentID:    upload.ID,
		CopyIndex:    0,
		PieceCID:     pieceCID,
		PieceID:      pieceID,
		RetrievalURL: retrievalURL,
	})
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: upload.ID,
		BucketID:  version.BucketID,
	}); err != nil {
		t.Fatalf("bind readable upload: %v", err)
	}
	if finalized, _, err := repos.Contents.FinalizeUploadIfTargetCopiesMet(ctx, repository.FinalizeUploadInput{ContentID: upload.ID}); err != nil {
		t.Fatalf("finalize upload: %v", err)
	} else if !finalized {
		t.Fatal("finalize upload = false, want true")
	}
}

func bindReaderPrimaryCommittedUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string, pieceCID string, retrievalURL string) int64 {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for primary bind: version=%v err=%v", version, err)
	}
	upload := readerContentForVersion(t, repos, version)
	primary, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: version.BucketID, ProviderID: onChainID(t, "101"), CopyIndex: 0, CreatedByContentID: upload.ID})
	if err != nil {
		t.Fatalf("primary binding: %v", err)
	}
	secondary, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: version.BucketID, ProviderID: onChainID(t, "202"), CopyIndex: 1, CreatedByContentID: upload.ID})
	if err != nil {
		t.Fatalf("secondary binding: %v", err)
	}
	if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: primary.ID, DataSetID: onChainID(t, "1001"), ClientDataSetID: onChainIDPtr(t, "9001")}); err != nil {
		t.Fatalf("primary ready: %v", err)
	}
	if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: secondary.ID, DataSetID: onChainID(t, "2002"), ClientDataSetID: onChainIDPtr(t, "9002")}); err != nil {
		t.Fatalf("secondary ready: %v", err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{
		{StorageDataSetID: primary.ID, CopyIndex: 0, TransferMethod: model.StorageCopyTransferMethodIngress, ProviderID: onChainID(t, "101")},
		{StorageDataSetID: secondary.ID, CopyIndex: 1, TransferMethod: model.StorageCopyTransferMethodPeerPull, ProviderID: onChainID(t, "202")},
	}); err != nil {
		t.Fatalf("create copy rows: %v", err)
	}
	testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
		ContentID:    upload.ID,
		CopyIndex:    0,
		PieceCID:     pieceCID,
		PieceID:      onChainIDPtr(t, "1"),
		RetrievalURL: retrievalURL,
	})
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: upload.ID,
		BucketID:  version.BucketID,
	}); err != nil {
		t.Fatalf("bind primary committed: %v", err)
	}
	return upload.ID
}

func TestTeeReadCloserReadReturnsEOFBeforeRehydrationCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pr, pw := io.Pipe()
		_ = pr.Close()
		done := make(chan struct{})
		body := &teeReadCloser{
			reader:     bytes.NewReader(nil),
			source:     io.NopCloser(bytes.NewReader(nil)),
			pipeWriter: pw,
			done:       done,
		}

		errCh := make(chan error, 1)
		go func() {
			_, err := body.Read(make([]byte, 1))
			errCh <- err
		}()

		select {
		case err := <-errCh:
			close(done)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("Read error = %v, want EOF", err)
			}
		case <-time.After(time.Second):
			close(done)
			t.Fatalf("Read blocked waiting for cache rehydration to finish: %v", <-errCh)
		}
	})
}

func buildTestCID(t *testing.T) string {
	t.Helper()
	hash, err := multihash.Sum([]byte("dummy-piece-data"), multihash.SHA2_256, -1)
	if err != nil {
		t.Fatalf("building multihash: %v", err)
	}
	return cid.NewCidV1(cid.Raw, hash).String()
}
