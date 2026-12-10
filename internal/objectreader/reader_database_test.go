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

func TestOpenServesDatabaseVersionWithoutCacheOrProvider(t *testing.T) {
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := &model.Bucket{Name: "database-reader-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	versions := map[string]*model.ObjectVersion{}
	for key, data := range map[string]string{"empty.txt": "", "small.txt": "small"} {
		version := &model.ObjectVersion{
			VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: key,
			Size: int64(len(data)), ETag: "etag-" + key, ContentType: "text/plain", InlineData: []byte(data),
		}
		if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
			t.Fatalf("create %s: %v", key, err)
		}
		versions[key] = version
	}

	touched := func(what string) { t.Errorf("read of a database version touched the %s", what) }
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
		if result.Source != SourceDatabase || result.CacheMiss {
			t.Fatalf("result = source:%s cacheMiss:%t, want database without a miss", result.Source, result.CacheMiss)
		}
		return string(body)
	}

	for key, want := range map[string]string{"empty.txt": "", "small.txt": "small"} {
		t.Run(key, func(t *testing.T) {
			current, err := reader.Open(ctx, bucket.Name, key, S3Visibility)
			if got := read(t, current, err); got != want || current.Size != int64(len(want)) {
				t.Fatalf("current body = %q size %d, want %q", got, current.Size, want)
			}
			byVersion, err := reader.OpenVersion(ctx, bucket.Name, key, versions[key].VersionID, S3Visibility)
			if got := read(t, byVersion, err); got != want {
				t.Fatalf("version body = %q, want %q", got, want)
			}
		})
	}

	ranged, err := reader.Open(ctx, bucket.Name, "small.txt", S3Visibility)
	if err != nil {
		t.Fatalf("open for range: %v", err)
	}
	ranged.LimitToRange(1, 3)
	if got := read(t, ranged, nil); got != "mal" {
		t.Fatalf("range body = %q, want mal", got)
	}
}
