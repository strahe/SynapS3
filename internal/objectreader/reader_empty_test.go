package objectreader

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/storage"
)

func TestOpenServesEmptyVersionWithoutCacheOrProvider(t *testing.T) {
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := &model.Bucket{Name: "empty-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	const key = "empty.txt"
	version := &model.ObjectVersion{
		VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: key, ETag: "empty", ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
		t.Fatal(err)
	}

	touched := func(what string) { t.Errorf("read of an empty version touched the %s", what) }
	mc := &testutil.MockCache{
		GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
			touched("cache")
			return nil, nil, io.ErrUnexpectedEOF
		},
		PutFunc: func(context.Context, string, string, io.Reader, int64) (*cache.ObjectInfo, error) {
			touched("cache")
			return nil, io.ErrUnexpectedEOF
		},
	}
	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
			touched("storage provider")
			return nil, io.ErrUnexpectedEOF
		},
	}
	reader := newTestReader(repos, mc, storageClient, slog.Default())

	read := func(t *testing.T, result *Result, err error) string {
		t.Helper()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = result.Body.Close() }()
		body, err := io.ReadAll(result.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if result.Source != SourceEmpty || result.CacheMiss {
			t.Fatalf("result = source:%s cacheMiss:%t, want empty without a miss", result.Source, result.CacheMiss)
		}
		return string(body)
	}

	current, err := reader.Open(ctx, bucket.Name, key, S3Visibility)
	if got := read(t, current, err); got != "" || current.Size != 0 {
		t.Fatalf("current body = %q size %d, want empty", got, current.Size)
	}
	byVersion, err := reader.OpenVersion(ctx, bucket.Name, key, version.VersionID, S3Visibility)
	if got := read(t, byVersion, err); got != "" || byVersion.Size != 0 {
		t.Fatalf("version body = %q size %d, want empty", got, byVersion.Size)
	}
}
