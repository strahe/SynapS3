package app

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

func TestBindCacheDirectoryReplacesOnlyAnUnmarkedEmptyDirectory(t *testing.T) {
	database := testutil.NewTestDB(t)
	original := t.TempDir()
	repos := bindDatabaseWithCachedContent(t, database, original)
	before := deploymentIdentityRows(t, database)[0]

	if err := bindTestCache(t, repos, original); err != nil {
		t.Fatalf("starting with only the original marker: %v", err)
	}
	if got := deploymentIdentityRows(t, database)[0]; !sameDeploymentIdentity(before, got) || cacheMarker(t, original) != before.CacheID {
		t.Fatalf("restarting with the original marker changed the binding: %+v", got)
	}
	if got := objectCacheRow(t, database); !got.InCache {
		t.Fatalf("restarting with the original marker cleared cache presence: %+v", got)
	}

	replacement := t.TempDir()
	if err := bindTestCache(t, repos, replacement); err != nil {
		t.Fatal(err)
	}
	after := deploymentIdentityRows(t, database)[0]
	if after.CacheBoundAt == nil || after.CacheID == before.CacheID || cacheMarker(t, replacement) != after.CacheID {
		t.Fatalf("replacement binding = %+v, want a new confirmed identity", after)
	}
	if got := objectCacheRow(t, database); got.InCache {
		t.Fatalf("cache presence survived replacement: %+v", got)
	}
	if err := bindTestCache(t, repos, original); !errors.Is(err, repository.ErrCacheMismatch) {
		t.Fatalf("starting with the old directory = %v, want ErrCacheMismatch", err)
	}
	if got := deploymentIdentityRows(t, database)[0]; !sameDeploymentIdentity(after, got) || cacheMarker(t, original) != before.CacheID {
		t.Fatalf("refusing the old directory changed the binding: %+v", got)
	}
}

func TestBindCacheDirectoryNormalizesPathBeforeInspection(t *testing.T) {
	database := testutil.NewTestDB(t)
	base := t.TempDir()
	original := filepath.Join(base, "cache")
	repos := bindDatabaseWithCachedContent(t, database, original)
	before := deploymentIdentityRows(t, database)[0]
	foreign := filepath.Join(base, "foreign")
	foreignID := uuid.NewString()
	if err := cache.WriteIdentity(foreign, foreignID); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		dir     string
		id      string
		wantErr error
	}{
		{original, before.CacheID, nil},
		{foreign, foreignID, repository.ErrCacheMismatch},
	} {
		t.Run(filepath.Base(tc.dir), func(t *testing.T) {
			alias := base + "/missing/../" + filepath.Base(tc.dir)
			if err := bindTestCache(t, repos, alias); !errors.Is(err, tc.wantErr) {
				t.Fatalf("binding %s = %v, want %v", alias, err, tc.wantErr)
			}
			if got := deploymentIdentityRows(t, database)[0]; !sameDeploymentIdentity(before, got) || cacheMarker(t, tc.dir) != tc.id {
				t.Fatalf("binding %s changed the cache identity: %+v", alias, got)
			}
			if got := objectCacheRow(t, database); !got.InCache {
				t.Fatalf("binding %s cleared cache presence: %+v", alias, got)
			}
		})
	}
}

type lateCacheMount struct {
	repository.DeploymentIdentityRepository
	mount func()
}

func (r lateCacheMount) BindOrVerify(ctx context.Context, input repository.BindDeploymentIdentityInput) (*model.DeploymentIdentity, error) {
	identity, err := r.DeploymentIdentityRepository.BindOrVerify(ctx, input)
	if err == nil {
		r.mount()
	}
	return identity, err
}

func TestBindCacheDirectoryRechecksReplacementBeforeCommit(t *testing.T) {
	for _, kind := range []string{"original", "foreign", "unmarked data"} {
		t.Run(kind, func(t *testing.T) {
			db := testutil.NewTestDB(t)
			root := t.TempDir()
			original := filepath.Join(root, "original")
			repos := bindDatabaseWithCachedContent(t, db, original)
			before := deploymentIdentityRows(t, db)[0]
			dir, volume := filepath.Join(root, "cache"), filepath.Join(root, "volume")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "original":
				volume = original
			case "foreign":
				if err := cache.WriteIdentity(volume, uuid.NewString()); err != nil {
					t.Fatal(err)
				}
			case "unmarked data":
				writeTestCacheFiles(t, volume, map[string]string{"bucket/.contents/1": "content"})
			}
			marker := cacheMarker(t, volume)
			mounted := lateCacheMount{repos.DeploymentIdentity, func() {
				if err := os.Rename(dir, filepath.Join(root, "empty")); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(volume, dir); err != nil {
					t.Fatal(err)
				}
			}}
			identity := testutil.DefaultContextIdentity
			if _, err := bindCacheDirectory(t.Context(), mounted, dir, identity.Payer.Hex(), int64(identity.ChainID), slog.Default()); err == nil {
				t.Error("replaced a cache directory that changed during startup")
			}
			if got := deploymentIdentityRows(t, db)[0]; !sameDeploymentIdentity(before, got) || cacheMarker(t, dir) != marker {
				t.Fatalf("cache identity changed after a late mount: %+v", got)
			}
			if got := objectCacheRow(t, db); !got.InCache {
				t.Fatalf("cache presence cleared after a late mount: %+v", got)
			}
		})
	}
}

func TestBindCacheDirectoryReplacementFailurePreservesBinding(t *testing.T) {
	for _, tt := range []struct {
		name       string
		unwritable bool
	}{
		{name: "cannot create cache directory", unwritable: true},
		{name: "cannot clear cache presence"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.unwritable && (runtime.GOOS == "windows" || os.Geteuid() == 0) {
				t.Skip("requires unprivileged POSIX permissions")
			}
			database := testutil.NewTestDB(t)
			repos := bindDatabaseWithCachedContent(t, database, t.TempDir())
			before := deploymentIdentityRows(t, database)[0]
			cached := objectCacheRow(t, database)
			parent := t.TempDir()
			dir := filepath.Join(parent, "cache")
			if tt.unwritable {
				if err := os.Chmod(parent, 0o500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })
			} else {
				t.Cleanup(testutil.FailWrites(t, database, "object_cache", "UPDATE", "NOT NEW.in_cache", "cache update failed"))
			}

			err := bindTestCache(t, repos, dir)
			if tt.unwritable {
				if !errors.Is(err, os.ErrPermission) {
					t.Fatalf("creating replacement = %v, want permission error", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "cache update failed") {
				t.Fatalf("replacing cache = %v, want injected database failure", err)
			}
			if got := deploymentIdentityRows(t, database)[0]; !sameDeploymentIdentity(before, got) {
				t.Fatalf("binding after failure = %+v, want %+v", got, before)
			}
			if got := objectCacheRow(t, database); !got.InCache || got.CachePresenceGeneration != cached.CachePresenceGeneration {
				t.Fatalf("cache presence after failure = %+v, want %+v", got, cached)
			}
			if entries, err := os.ReadDir(dir); len(entries) != 0 || (err != nil && !errors.Is(err, os.ErrNotExist)) {
				t.Fatalf("replacement directory after failure = %v, %v", entries, err)
			}
		})
	}
}

func TestBindCacheDirectoryResumesReplacementBeforePublication(t *testing.T) {
	database := testutil.NewTestDB(t)
	original := t.TempDir()
	repos := bindDatabaseWithCachedContent(t, database, original)
	dir := t.TempDir()
	pendingID := uuid.NewString()
	if _, err := cache.PrepareIdentity(dir, pendingID); err != nil {
		t.Fatal(err)
	}
	if err := repos.DeploymentIdentity.ReplaceCache(t.Context(), cacheMarker(t, original), pendingID); err != nil {
		t.Fatal(err)
	}
	if err := bindTestCache(t, repos, original); !errors.Is(err, repository.ErrCacheClaimed) {
		t.Fatalf("starting with the old directory while pending = %v, want ErrCacheClaimed", err)
	}
	if err := bindTestCache(t, repos, dir); err != nil {
		t.Fatal(err)
	}
	if got := deploymentIdentityRows(t, database)[0]; got.CacheBoundAt == nil || got.CacheID != pendingID || cacheMarker(t, dir) != pendingID {
		t.Fatalf("resumed binding = %+v, want confirmed %s", got, pendingID)
	}
}

func bindDatabaseWithCachedContent(t *testing.T, database *bun.DB, dir string) *repository.Repositories {
	t.Helper()
	repos := repository.NewRepositories(database)
	if err := bindTestCache(t, repos, dir); err != nil {
		t.Fatal(err)
	}
	seedCachedContent(t, database, repos)
	return repos
}

func objectCacheRow(t *testing.T, database *bun.DB) model.ObjectCache {
	t.Helper()
	var row model.ObjectCache
	if err := database.NewSelect().Model(&row).Scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	return row
}
