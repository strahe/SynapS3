package app

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

func TestBindCacheDirectoryCompletesBinding(t *testing.T) {
	payer, chainID := testutil.DefaultContextIdentity.Payer.Hex(), int64(testutil.DefaultContextIdentity.ChainID)
	pendingIdentity := func(t *testing.T, repos *repository.Repositories) string {
		t.Helper()
		identity, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), repository.BindDeploymentIdentityInput{Payer: payer, ChainID: chainID})
		if err != nil || identity.CacheBoundAt != nil {
			t.Fatalf("pending identity = %#v, %v", identity, err)
		}
		return identity.CacheID
	}
	tests := []struct {
		name string
		// setup prepares the database and cache directory and returns the
		// cache identifier the binding must keep, or "" for a fresh one.
		setup func(t *testing.T, database *bun.DB, repos *repository.Repositories, dir string) string
	}{
		{
			name: "new database, empty directory",
			setup: func(t *testing.T, _ *bun.DB, _ *repository.Repositories, dir string) string {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				return ""
			},
		},
		{
			name: "upgraded database, populated unmarked directory",
			setup: func(t *testing.T, database *bun.DB, repos *repository.Repositories, dir string) string {
				cacheID := pendingIdentity(t, repos)
				seedCachedContent(t, database, repos)
				writeTestCacheFiles(t, dir, map[string]string{"bucket/.contents/1": "content", ".multipart/u/1": "part"})
				return cacheID
			},
		},
		{
			name: "pending database, empty directory",
			setup: func(t *testing.T, _ *bun.DB, repos *repository.Repositories, dir string) string {
				cacheID := pendingIdentity(t, repos)
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				return cacheID
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testutil.NewTestDB(t)
			repos := repository.NewRepositories(database)
			dir := filepath.Join(t.TempDir(), "cache")
			keep := tt.setup(t, database, repos, dir)
			before := cacheDirSizes(t, dir)

			if err := bindCacheDirectory(t.Context(), repos.DeploymentIdentity, dir, payer, chainID); err != nil {
				t.Fatal(err)
			}
			rows := deploymentIdentityRows(t, database)
			if len(rows) != 1 || rows[0].CacheBoundAt == nil || (keep != "" && rows[0].CacheID != keep) {
				t.Fatalf("deployment identity after binding = %+v, want bound to %q", rows, keep)
			}
			if marker := cacheMarker(t, dir); marker != rows[0].CacheID {
				t.Fatalf("identity file = %q, want %q", marker, rows[0].CacheID)
			}
			after := cacheDirSizes(t, dir)
			delete(after, ".synaps3-cache-id")
			if !maps.Equal(before, after) {
				t.Fatalf("cache directory after binding = %v, want %v", after, before)
			}
			if err := bindCacheDirectory(t.Context(), repos.DeploymentIdentity, dir, payer, chainID); err != nil {
				t.Fatalf("binding again: %v", err)
			}
		})
	}
}

func TestBindCacheDirectoryConfirmsWrittenIdentity(t *testing.T) {
	database := testutil.NewTestDB(t)
	repos := repository.NewRepositories(database)
	payer, chainID := testutil.DefaultContextIdentity.Payer.Hex(), int64(testutil.DefaultContextIdentity.ChainID)
	pending, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), repository.BindDeploymentIdentityInput{Payer: payer, ChainID: chainID})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "cache")
	if err := cache.WriteIdentity(dir, pending.CacheID); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, ".synaps3-cache-id")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if err := bindCacheDirectory(t.Context(), repos.DeploymentIdentity, dir, payer, chainID); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) {
		t.Fatalf("identity file was rewritten: %v", err)
	}
	if rows := deploymentIdentityRows(t, database); len(rows) != 1 || rows[0].CacheID != pending.CacheID || rows[0].CacheBoundAt == nil {
		t.Fatalf("deployment identity after binding = %+v", rows)
	}
}

func seedCachedContent(t *testing.T, database *bun.DB, repos *repository.Repositories) {
	t.Helper()
	bucket := &model.Bucket{Name: "bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if _, err := database.NewInsert().Model(bucket).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	content, err := repos.Contents.EnsureContent(t.Context(), repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 7, Checksum: testutil.StorageChecksum("content"), RequestedCopies: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := database.NewInsert().Model(&model.ObjectCache{ContentID: content.ID, InCache: true, CreatedAt: now, UpdatedAt: now}).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func cacheMarker(t *testing.T, dir string) string {
	t.Helper()
	state, err := cache.InspectDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return state.ID
}
