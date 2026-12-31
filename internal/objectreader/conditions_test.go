package objectreader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/storage"
)

type metadataCheckBucketRepository struct{ repository.BucketRepository }

func (metadataCheckBucketRepository) GetByName(context.Context, string) (*model.Bucket, error) {
	return &model.Bucket{ID: 1, Status: model.BucketStatusActive}, nil
}

type metadataCheckObjectRepository struct {
	repository.ObjectRepository
	version     *model.ObjectVersion
	replacement *model.ObjectVersion
}

func (r *metadataCheckObjectRepository) GetCurrentVersionByBucketAndKey(context.Context, int64, string) (*model.ObjectVersion, error) {
	return r.version, nil
}

func (r *metadataCheckObjectRepository) GetVersionByBucketKeyAndID(context.Context, int64, string, string) (*model.ObjectVersion, error) {
	return r.version, nil
}

func (r *metadataCheckObjectRepository) GetCurrentVersionByObjectID(context.Context, int64) (*model.ObjectVersion, error) {
	if r.replacement != nil {
		r.version = r.replacement
	}
	return r.version, nil
}

func (*metadataCheckObjectRepository) RecordContentCacheAccess(context.Context, int64, time.Time) error {
	return nil
}

func TestMissingContentRechecksVersion(t *testing.T) {
	old := &model.ObjectVersion{VersionID: "old", ContentID: new(int64(1)), Size: 3}
	replacement := &model.ObjectVersion{VersionID: "new", ContentID: new(int64(2)), Size: 3, InCache: true}
	rejected := errors.New("source changed")
	for _, tc := range []struct {
		name     string
		current  *model.ObjectVersion
		explicit bool
		wantErr  error
	}{
		{name: "key removed", wantErr: ErrNoSuchKey},
		{name: "delete marker", current: &model.ObjectVersion{VersionID: "marker", IsDeleteMarker: true}, wantErr: ErrNoSuchKey},
		{name: "version removed", explicit: true, wantErr: ErrNoSuchVersion},
		{name: "readable replacement", current: replacement},
		{name: "replacement fails conditions", current: replacement, wantErr: rejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := &metadataCheckObjectRepository{version: old}
			repos := &repository.Repositories{Buckets: metadataCheckBucketRepository{}, Objects: objects}
			local := &testutil.MockCache{GetFunc: func(_ context.Context, _, key string) (io.ReadCloser, *cache.ObjectInfo, error) {
				if key == old.CacheKey() {
					objects.version = tc.current
					return nil, nil, os.ErrNotExist
				}
				return io.NopCloser(bytes.NewBufferString("new")), &cache.ObjectInfo{Size: 3}, nil
			}}
			reader := newTestReader(repos, local, nil, slog.Default())
			var got *Result
			var err error
			if tc.explicit {
				got, err = reader.OpenVersion(t.Context(), "bucket", "key", old.VersionID, S3Visibility)
			} else {
				got, err = reader.Open(t.Context(), "bucket", "key", S3Visibility, func(v *model.ObjectVersion) error {
					if v == replacement && tc.wantErr == rejected {
						return rejected
					}
					return nil
				})
			}
			if got != nil {
				defer func() { _ = got.Body.Close() }()
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("read error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if got == nil || got.VersionID != replacement.VersionID || !got.CacheMiss {
				t.Fatalf("read = %+v, want replacement after cache miss", got)
			}
			if body, err := io.ReadAll(got.Body); err != nil || string(body) != "new" {
				t.Fatalf("body = %q, %v; want replacement bytes", body, err)
			}
		})
	}
}

func TestMetadataCheckRejectsBeforeOpeningObjectData(t *testing.T) {
	for _, explicitVersion := range []bool{false, true} {
		name := "current version"
		if explicitVersion {
			name = "explicit version"
		}
		t.Run(name, func(t *testing.T) {
			version := &model.ObjectVersion{VersionID: "version", ETag: "etag"}
			repos := &repository.Repositories{
				Buckets: metadataCheckBucketRepository{},
				Objects: &metadataCheckObjectRepository{version: version},
			}
			localCache := &testutil.MockCache{
				GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
					t.Fatal("rejected metadata check opened cached data")
					return nil, nil, os.ErrNotExist
				},
			}
			storageClient := &testutil.MockStorageClient{
				DownloadFunc: func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
					t.Fatal("rejected metadata check downloaded object data")
					return nil, errors.New("provider unavailable")
				},
			}
			reader := newTestReader(repos, localCache, storageClient, slog.Default())
			rejected := errors.New("metadata condition failed")
			check := func(got *model.ObjectVersion) error {
				if got != version {
					t.Fatalf("checked version = %#v, want resolved version", got)
				}
				return rejected
			}
			var result *Result
			var err error
			if explicitVersion {
				result, err = reader.OpenVersion(t.Context(), "bucket", "key", version.VersionID, S3Visibility, check)
			} else {
				result, err = reader.Open(t.Context(), "bucket", "key", S3Visibility, check)
			}
			if result != nil || err != rejected {
				t.Fatalf("Open = %#v, %v; want nil and the original condition error", result, err)
			}
		})
	}
}

type metadataCheckContentRepository struct {
	repository.StorageContentRepository
	contentID int64
	pieceCID  string
}

func (r metadataCheckContentRepository) ListReadableCommittedCopies(_ context.Context, id int64) ([]repository.ReadableStorageCopy, error) {
	if id != r.contentID {
		return nil, nil
	}
	return []repository.ReadableStorageCopy{{PieceCID: r.pieceCID, RetrievalURL: "https://provider.example/piece"}}, nil
}

type metadataCheckReadCloser struct {
	io.Reader
	closed bool
}

func (r *metadataCheckReadCloser) Close() error {
	r.closed = true
	return nil
}

func TestOpenStopsAfterSecondVersionChange(t *testing.T) {
	old := &model.ObjectVersion{VersionID: "old", ContentID: new(int64(1)), Size: 3}
	remote := &model.ObjectVersion{VersionID: "remote", ContentID: new(int64(2)), Size: 6}
	for _, tc := range []struct {
		name    string
		current *model.ObjectVersion
		wantErr error
	}{
		{"overwritten", &model.ObjectVersion{VersionID: "latest", ContentID: new(int64(3)), Size: 3}, ErrContentUnavailable},
		{"delete marker", &model.ObjectVersion{VersionID: "marker", IsDeleteMarker: true}, ErrNoSuchKey},
		{"removed", nil, ErrNoSuchKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := &metadataCheckObjectRepository{version: old}
			repos := &repository.Repositories{
				Buckets:  metadataCheckBucketRepository{},
				Objects:  objects,
				Contents: metadataCheckContentRepository{contentID: *remote.ContentID, pieceCID: buildTestCID(t)},
			}
			local := &testutil.MockCache{GetFunc: func(_ context.Context, _, key string) (io.ReadCloser, *cache.ObjectInfo, error) {
				if key == old.CacheKey() {
					objects.version = remote
				} else if key != remote.CacheKey() {
					t.Fatal("read restarted more than once")
				}
				return nil, nil, os.ErrNotExist
			}}
			body := &metadataCheckReadCloser{Reader: bytes.NewBufferString("remote")}
			client := &testutil.MockStorageClient{DownloadFunc: func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
				objects.version = tc.current
				return body, nil
			}}
			reader := newTestReader(repos, local, client, slog.Default())
			got, err := reader.Open(t.Context(), "bucket", "key", S3Visibility)
			if got != nil || !errors.Is(err, tc.wantErr) || !errors.Is(err, ErrCacheMiss) || !body.closed {
				t.Fatalf("Open = %v, %v, closed = %v; want %v after cache miss and closed stream", got, err, body.closed, tc.wantErr)
			}
		})
	}
}

func TestMetadataCheckRunsAgainAfterCurrentVersionChanges(t *testing.T) {
	contentID := int64(1)
	old := &model.ObjectVersion{VersionID: "old", ObjectID: 1, ContentID: &contentID, Size: 6, ETag: "old-etag"}
	replacement := &model.ObjectVersion{VersionID: "replacement", ObjectID: 1, ContentID: &contentID, Size: 6, ETag: "new-etag"}
	repos := &repository.Repositories{
		Buckets:  metadataCheckBucketRepository{},
		Objects:  &metadataCheckObjectRepository{version: old, replacement: replacement},
		Contents: metadataCheckContentRepository{contentID: contentID, pieceCID: buildTestCID(t)},
	}
	cacheOpens := 0
	localCache := &testutil.MockCache{
		GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
			cacheOpens++
			return nil, nil, os.ErrNotExist
		},
	}
	body := &metadataCheckReadCloser{Reader: bytes.NewReader([]byte("object"))}
	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
			return body, nil
		},
	}
	reader := newTestReader(repos, localCache, storageClient, slog.Default())
	rejected := errors.New("ETag changed")
	checked := make([]string, 0, 2)
	result, err := reader.Open(t.Context(), "bucket", "key", S3Visibility, func(version *model.ObjectVersion) error {
		checked = append(checked, version.VersionID)
		if version.ETag != old.ETag {
			return rejected
		}
		return nil
	})
	if result != nil || !errors.Is(err, rejected) || !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("Open = %#v, %v; want rejection of the replacement version after cache miss", result, err)
	}
	if len(checked) != 2 || checked[0] != old.VersionID || checked[1] != replacement.VersionID {
		t.Fatalf("checked versions = %v; want old then replacement", checked)
	}
	if !body.closed || cacheOpens != 1 {
		t.Fatalf("old body closed=%v, cache opens=%d; replacement data must remain unopened", body.closed, cacheOpens)
	}
}
