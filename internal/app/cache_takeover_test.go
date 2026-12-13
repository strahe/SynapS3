package app

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

func TestTakeOverCacheChangesNothingUntilConfirmed(t *testing.T) {
	tests := []struct {
		name         string
		bound        bool
		files        func(cacheID string) map[string]string
		confirm      bool
		wantErr      error
		wantReported bool
	}{
		{
			name:    "directory with content",
			bound:   true,
			files:   func(string) map[string]string { return map[string]string{"bucket/.contents/1": "content"} },
			confirm: true,
			wantErr: ErrCacheTakeoverDirNotEmpty,
		},
		{
			name:    "directory with a damaged identity file",
			bound:   true,
			files:   func(string) map[string]string { return map[string]string{".synaps3-cache-id": "damaged"} },
			confirm: true,
			wantErr: ErrCacheTakeoverDirNotEmpty,
		},
		{
			name:  "directory with another database's identity file",
			bound: true,
			files: func(string) map[string]string {
				return map[string]string{".synaps3-cache-id": "22222222-2222-4222-8222-222222222222\n"}
			},
			confirm: true,
			wantErr: ErrCacheTakeoverDirNotEmpty,
		},
		{name: "database that never used a cache", confirm: true, wantErr: repository.ErrNoCacheToTakeOver},
		{
			name:         "declined, only the identity file left",
			bound:        true,
			files:        func(cacheID string) map[string]string { return map[string]string{".synaps3-cache-id": cacheID + "\n"} },
			wantReported: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testutil.NewTestDB(t)
			cacheID := ""
			if tt.bound {
				cacheID = bindDatabaseWithCachedContent(t, database)
			}
			dir := filepath.Join(t.TempDir(), "cache")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if tt.files != nil {
				writeTestCacheFiles(t, dir, tt.files(cacheID))
			}
			beforeFiles, beforeRows, beforeCache := cacheDirSizes(t, dir), deploymentIdentityRows(t, database), objectCacheRows(t, database)

			reported := false
			applied, err := TakeOverCache(t.Context(), CacheTakeoverOptions{
				Database: database, CacheDir: dir,
				Confirm: func(*repository.CacheLossReport) (bool, error) {
					reported = true
					return tt.confirm, nil
				},
			})
			if applied || !errors.Is(err, tt.wantErr) || reported != tt.wantReported {
				t.Fatalf("TakeOverCache = %t, %v, reported %t; want %v, reported %t", applied, err, reported, tt.wantErr, tt.wantReported)
			}
			if after := cacheDirSizes(t, dir); !maps.Equal(beforeFiles, after) {
				t.Fatalf("cache directory = %v, want %v", after, beforeFiles)
			}
			if after := deploymentIdentityRows(t, database); !slices.EqualFunc(beforeRows, after, sameDeploymentIdentity) {
				t.Fatalf("deployment identity = %+v, want %+v", after, beforeRows)
			}
			if after := objectCacheRows(t, database); !slices.Equal(beforeCache, after) {
				t.Fatalf("cache presence = %v, want %v", after, beforeCache)
			}
		})
	}
}

func TestTakeOverCacheBindsTheNewDirectory(t *testing.T) {
	database := testutil.NewTestDB(t)
	oldCacheID := bindDatabaseWithCachedContent(t, database)
	dir := filepath.Join(t.TempDir(), "cache")

	applied, err := TakeOverCache(t.Context(), CacheTakeoverOptions{
		Database: database, CacheDir: dir,
		Confirm: func(*repository.CacheLossReport) (bool, error) { return true, nil },
	})
	if !applied || err != nil {
		t.Fatalf("TakeOverCache = %t, %v", applied, err)
	}
	rows := deploymentIdentityRows(t, database)
	if len(rows) != 1 || rows[0].CacheID == oldCacheID || rows[0].CacheBoundAt == nil {
		t.Fatalf("deployment identity = %+v, want bound to a new identifier", rows)
	}
	if marker := cacheMarker(t, dir); marker != rows[0].CacheID {
		t.Fatalf("identity file = %q, want %q", marker, rows[0].CacheID)
	}
	if cached := objectCacheRows(t, database); slices.ContainsFunc(cached, func(row string) bool { return strings.Contains(row, "in_cache=true") }) {
		t.Fatalf("cache presence after takeover = %v, want nothing cached", cached)
	}
	identity := testutil.DefaultContextIdentity
	if err := bindCacheDirectory(t.Context(), repository.NewRepositories(database).DeploymentIdentity, dir, identity.Payer.Hex(), int64(identity.ChainID)); err != nil {
		t.Fatalf("starting with the new directory: %v", err)
	}
}

func TestTakeOverCacheCompletesAfterACrash(t *testing.T) {
	identity := testutil.DefaultContextIdentity
	start := func(ctx context.Context, database *bun.DB, dir string) error {
		return bindCacheDirectory(ctx, repository.NewRepositories(database).DeploymentIdentity, dir, identity.Payer.Hex(), int64(identity.ChainID))
	}
	takeOverAgain := func(ctx context.Context, database *bun.DB, dir string) error {
		_, err := TakeOverCache(ctx, CacheTakeoverOptions{
			Database: database, CacheDir: dir,
			Confirm: func(*repository.CacheLossReport) (bool, error) { return true, nil },
		})
		return err
	}
	tests := []struct {
		name            string
		oldIdentityFile bool
		finish          func(ctx context.Context, database *bun.DB, dir string) error
	}{
		{name: "takeover again", finish: takeOverAgain},
		{name: "start", finish: start},
		{name: "old identity file left and removed, takeover again", oldIdentityFile: true, finish: takeOverAgain},
		{name: "old identity file left and removed, start", oldIdentityFile: true, finish: start},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testutil.NewTestDB(t)
			oldCacheID := bindDatabaseWithCachedContent(t, database)
			if err := repository.NewRepositories(database).CacheTakeover.Rebind(t.Context(), uuid.NewString()); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(t.TempDir(), "cache")
			if tt.oldIdentityFile {
				if err := cache.WriteIdentity(dir, oldCacheID); err != nil {
					t.Fatal(err)
				}
				if err := start(t.Context(), database, dir); !errors.Is(err, repository.ErrCacheClaimed) {
					t.Fatalf("start = %v, want %v", err, repository.ErrCacheClaimed)
				}
				if err := takeOverAgain(t.Context(), database, dir); !errors.Is(err, ErrCacheTakeoverDirNotEmpty) {
					t.Fatalf("takeover = %v, want %v", err, ErrCacheTakeoverDirNotEmpty)
				}
				if err := os.Remove(filepath.Join(dir, ".synaps3-cache-id")); err != nil {
					t.Fatal(err)
				}
			}

			if err := tt.finish(t.Context(), database, dir); err != nil {
				t.Fatal(err)
			}
			rows := deploymentIdentityRows(t, database)
			if len(rows) != 1 || rows[0].CacheBoundAt == nil {
				t.Fatalf("deployment identity = %+v, want bound", rows)
			}
			if marker := cacheMarker(t, dir); marker != rows[0].CacheID {
				t.Fatalf("identity file = %q, want %q", marker, rows[0].CacheID)
			}
		})
	}
}

// bindDatabaseWithCachedContent binds the database to another cache directory,
// records a cached content, and returns the cache identifier.
func bindDatabaseWithCachedContent(t *testing.T, database *bun.DB) string {
	t.Helper()
	repos := repository.NewRepositories(database)
	identity := testutil.DefaultContextIdentity
	if err := bindCacheDirectory(t.Context(), repos.DeploymentIdentity, filepath.Join(t.TempDir(), "original"), identity.Payer.Hex(), int64(identity.ChainID)); err != nil {
		t.Fatal(err)
	}
	seedCachedContent(t, database, repos)
	return deploymentIdentityRows(t, database)[0].CacheID
}

func objectCacheRows(t *testing.T, database *bun.DB) []string {
	t.Helper()
	var rows []model.ObjectCache
	if err := database.NewSelect().Model(&rows).Order("content_id").Scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, fmt.Sprintf("%d in_cache=%t presence=%d", row.ContentID, row.InCache, row.CachePresenceGeneration))
	}
	return out
}
