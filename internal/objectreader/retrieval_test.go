package objectreader

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
)

func TestColdReadUsesSavedRetrievalURL(t *testing.T) {
	payload := bytes.Repeat([]byte("cold read"), 128)
	info, err := piece.CalculateFromBytes(payload)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range testutil.RetrievalCases() {
		t.Run(tc.Name, func(t *testing.T) {
			ctx := t.Context()
			source, url := tc.Serve(t, info.CIDv2, payload)
			service, err := storage.New(storage.Options{HTTPClient: source.Client()})
			if err != nil {
				t.Fatal(err)
			}
			client := synapse.AdaptStorageService(service, nil, storage.ContextIdentity{})
			files, err := cache.NewFilesystem(t.TempDir(), 0)
			if err != nil {
				t.Fatal(err)
			}
			db := testutil.NewTestDB(t)
			repos := repository.NewRepositories(db)
			bucket := testutil.SeedBucket(t, db, "cold-read")
			version := withReaderContent(t, repos, &model.ObjectVersion{
				VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: "piece",
				Size: int64(len(payload)), Checksum: testutil.StorageChecksum(string(payload)), ETag: "etag",
			})
			if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
				t.Fatal(err)
			}
			acceptReaderVersionUpload(t, db, repos, version.VersionID, info.CIDv2.String(), url)
			tracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
			reader := New(repos, files, client, cacheaccess.NewGate(), tracker, cache.EvictionPolicyAfterUpload, nil, nil)
			got, err := reader.Open(ctx, bucket.Name, version.Key, S3Visibility)
			if tc.NotFound {
				download, ok := errors.AsType[*storage.DownloadError](err)
				if !errors.Is(err, ErrProviderDownload) || !ok || download.StatusCode != http.StatusNotFound {
					t.Fatalf("open = %v, want provider not found", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			body, readErr := io.ReadAll(got.Body)
			if err := got.Body.Close(); err != nil {
				t.Fatal(err)
			}
			if !got.CacheMiss || got.Source != SourceProvider || files.Exists(ctx, bucket.Name, version.CacheKey()) {
				t.Fatalf("expected an uncached provider read, got %+v", got)
			}
			if tc.Corrupt {
				mismatch, ok := errors.AsType[*storage.CIDMismatchError](readErr)
				if !ok || !mismatch.Expected.Equals(info.CIDv2) || len(body) >= len(payload) {
					t.Fatalf("read %d bytes, error = %v, want incomplete read and CID mismatch", len(body), readErr)
				}
				return
			}
			if readErr != nil || !bytes.Equal(body, payload) {
				t.Fatalf("read %d bytes, error = %v, want the original piece", len(body), readErr)
			}
		})
	}
}
