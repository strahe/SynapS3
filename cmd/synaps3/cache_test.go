package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

func TestCacheTakeoverAppliesOnlyWithYes(t *testing.T) {
	dsn, database := newCommandSchema(t)
	src := writeDatabaseCommandConfig(t, dsn, "")
	cfg, err := config.LoadSource(src)
	if err != nil {
		t.Fatal(err)
	}
	seedCacheTakeoverDatabase(t, database)
	before := readCacheTakeoverState(t, database)

	report := runCacheCommand(t, src, "cache", "takeover")
	for _, want := range []string{"lost.bin", "parts.bin", "The cache was not taken over"} {
		if !strings.Contains(report, want) {
			t.Fatalf("output without --yes does not mention %q:\n%s", want, report)
		}
	}
	if after := readCacheTakeoverState(t, database); after != before {
		t.Fatalf("database after a takeover without --yes = %+v, want %+v", after, before)
	}
	if _, err := os.Stat(cfg.Cache.Dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cache directory after a takeover without --yes: %v", err)
	}

	var result struct {
		Applied  bool `json:"applied"`
		Versions []struct {
			Key string `json:"key"`
		} `json:"versions"`
	}
	if err := json.Unmarshal([]byte(runCacheCommand(t, src, "cache", "takeover", "--yes", "--json")), &result); err != nil {
		t.Fatal(err)
	}
	if !result.Applied || len(result.Versions) != 1 || result.Versions[0].Key != "lost.bin" {
		t.Fatalf("takeover result = %+v, want lost.bin reported and the takeover applied", result)
	}
	after := readCacheTakeoverState(t, database)
	if after.CacheID == before.CacheID || !after.Bound || after.CachedContents != 0 || after.Uploads != "upload-in-progress:aborted" {
		t.Fatalf("database after takeover = %+v", after)
	}
	state, err := cache.InspectDir(cfg.Cache.Dir)
	if err != nil || state.ID != after.CacheID {
		t.Fatalf("cache directory identity = %q, %v; want %q", state.ID, err, after.CacheID)
	}
}

func runCacheCommand(t *testing.T, src config.Source, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	cmd := newRootCommand()
	cmd.Writer = &out
	if err := cmd.Run(t.Context(), append([]string{"synaps3", "--config", src.Path}, args...)); err != nil {
		t.Fatalf("synaps3 %s: %v", strings.Join(args, " "), err)
	}
	return out.String()
}

// seedCacheTakeoverDatabase migrates the database, binds it to a cache
// directory, and records a cached version and a multipart upload in progress.
func seedCacheTakeoverDatabase(t *testing.T, database *bun.DB) {
	t.Helper()
	ctx := t.Context()
	if err := db.RunMigrations(ctx, database); err != nil {
		t.Fatal(err)
	}
	repos := repository.NewRepositories(database)
	identity, err := repos.DeploymentIdentity.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{
		Payer: testutil.DefaultContextIdentity.Payer.Hex(), ChainID: int64(testutil.DefaultContextIdentity.ChainID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.DeploymentIdentity.ConfirmCacheBinding(ctx, identity.CacheID); err != nil {
		t.Fatal(err)
	}
	bucket := &model.Bucket{Name: "takeover", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if _, err := database.NewInsert().Model(bucket).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	content, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 200, Checksum: testutil.StorageChecksum("lost"), RequestedCopies: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, &model.ObjectVersion{
		VersionID: model.NewVersionID(), BucketID: bucket.ID, Key: "lost.bin", ContentID: &content.ID, Size: 200, ETag: "etag",
	}); err != nil {
		t.Fatal(err)
	}
	if err := repos.Multiparts.Create(ctx, &model.MultipartUpload{
		UploadID: "upload-in-progress", BucketID: bucket.ID, Key: "parts.bin", Status: model.MultipartStatusInitiated,
	}); err != nil {
		t.Fatal(err)
	}
	if err := repos.Multiparts.CreatePart(ctx, &model.MultipartPart{UploadID: "upload-in-progress", PartNumber: 1, Size: 5, ETag: "part"}); err != nil {
		t.Fatal(err)
	}
}

type cacheTakeoverState struct {
	CacheID        string
	Bound          bool
	CachedContents int
	Uploads        string
}

func readCacheTakeoverState(t *testing.T, database *bun.DB) cacheTakeoverState {
	t.Helper()
	var state cacheTakeoverState
	if err := database.NewRaw(`SELECT
			(SELECT cache_id FROM deployment_identity WHERE id = 1),
			(SELECT cache_bound_at IS NOT NULL FROM deployment_identity WHERE id = 1),
			(SELECT count(*) FROM object_cache WHERE in_cache),
			(SELECT COALESCE(string_agg(upload_id || ':' || status, ',' ORDER BY upload_id), '') FROM multipart_uploads)`).
		Scan(t.Context(), &state.CacheID, &state.Bound, &state.CachedContents, &state.Uploads); err != nil {
		t.Fatal(err)
	}
	return state
}
