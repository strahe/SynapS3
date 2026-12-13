package repository_test

import (
	"errors"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/uptrace/bun"
)

func TestDeploymentIdentityBindsOnceAndRejectsDifferentContext(t *testing.T) {
	database := testDB(t)
	repos := repository.NewRepositories(database)
	input := repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000A1", ChainID: 314159}
	first, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if first.Payer != "0x00000000000000000000000000000000000000a1" || first.CreatedAt.IsZero() {
		t.Fatalf("identity = %#v", first)
	}
	if _, err := database.NewInsert().Model(&model.S3Account{AccessKey: "bound-account", SecretKey: "secret", Role: "user"}).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	second, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil || !second.CreatedAt.Equal(first.CreatedAt) || first.CacheID == "" || second.CacheID != first.CacheID {
		t.Fatalf("repeat = %#v, %v", second, err)
	}
	for _, different := range []repository.BindDeploymentIdentityInput{
		{Payer: "0x00000000000000000000000000000000000000b2", ChainID: input.ChainID},
		{Payer: input.Payer, ChainID: 314},
	} {
		if _, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), different); !errors.Is(err, repository.ErrDeploymentIdentityMismatch) {
			t.Fatalf("different identity error = %v", err)
		}
	}
}

func TestDeploymentIdentityRefusesAccountOnlyDatabase(t *testing.T) {
	database := testDB(t)
	repos := repository.NewRepositories(database)
	if _, err := database.NewInsert().Model(&model.S3Account{AccessKey: "unbound-account", SecretKey: "secret", Role: "user"}).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159}); !errors.Is(err, repository.ErrDeploymentIdentityMissing) {
		t.Fatalf("unbound database error = %v", err)
	}
	count, err := database.NewSelect().Model((*model.DeploymentIdentity)(nil)).Count(t.Context())
	if err != nil || count != 0 {
		t.Fatalf("identity rows = %d, %v", count, err)
	}
}

func TestConcurrentDeploymentIdentityBindingHasOneWinner(t *testing.T) {
	database := testDB(t)
	repos := repository.NewRepositories(database)
	inputs := []repository.BindDeploymentIdentityInput{
		{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159},
		{Payer: "0x00000000000000000000000000000000000000b2", ChainID: 314159},
	}
	errorsByCall := make([]error, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	start := make(chan struct{})
	var done sync.WaitGroup
	for i := range inputs {
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, errorsByCall[i] = repos.DeploymentIdentity.BindOrVerify(t.Context(), inputs[i])
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	succeeded := 0
	for _, err := range errorsByCall {
		if err == nil {
			succeeded++
		} else if !errors.Is(err, repository.ErrDeploymentIdentityMismatch) {
			t.Fatal(err)
		}
	}
	if succeeded != 1 {
		t.Fatalf("successful competing bindings = %d", succeeded)
	}
}

const otherCacheID = "22222222-2222-4222-8222-222222222222"

var canonicalCacheID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type identityRow struct {
	count   int
	cacheID string
	boundAt *time.Time
}

func readIdentityRow(t *testing.T, database *bun.DB) identityRow {
	t.Helper()
	var rows []model.DeploymentIdentity
	if err := database.NewSelect().Model(&rows).Scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		return identityRow{}
	}
	return identityRow{count: len(rows), cacheID: rows[0].CacheID, boundAt: rows[0].CacheBoundAt}
}

func (row identityRow) equal(other identityRow) bool {
	if row.count != other.count || row.cacheID != other.cacheID || (row.boundAt == nil) != (other.boundAt == nil) {
		return false
	}
	return row.boundAt == nil || row.boundAt.Equal(*other.boundAt)
}

func TestDeploymentIdentityCacheBindingRefusalsChangeNothing(t *testing.T) {
	type identityState int
	const (
		noIdentity identityState = iota
		pendingIdentity
		boundIdentity
	)
	tests := []struct {
		name          string
		state         identityState
		records       bool
		cachedContent bool
		uploadPart    model.MultipartStatus
		ownMarker     bool
		marker        string
		content       bool
		wantErr       error
	}{
		{name: "new database, directory with content", content: true, wantErr: repository.ErrCacheNotEmpty},
		{name: "new database, empty directory with another marker", marker: otherCacheID, wantErr: repository.ErrCacheClaimed},
		{name: "records without identity", records: true, content: true, wantErr: repository.ErrDeploymentIdentityMissing},
		{name: "pending, still new, directory with content", state: pendingIdentity, content: true, wantErr: repository.ErrCacheNotEmpty},
		{name: "pending, directory with content and another marker", state: pendingIdentity, records: true, marker: otherCacheID, content: true, wantErr: repository.ErrCacheMismatch},
		{name: "pending, empty directory, cached content recorded", state: pendingIdentity, cachedContent: true, wantErr: repository.ErrCacheMissing},
		{name: "pending, empty directory, part of an initiated upload recorded", state: pendingIdentity, uploadPart: model.MultipartStatusInitiated, wantErr: repository.ErrCacheMissing},
		{name: "pending, empty directory with another marker", state: pendingIdentity, records: true, marker: otherCacheID, wantErr: repository.ErrCacheClaimed},
		{name: "bound, no marker", state: boundIdentity, records: true, content: true, wantErr: repository.ErrCacheMissing},
		{name: "bound, another marker", state: boundIdentity, records: true, marker: otherCacheID, content: true, wantErr: repository.ErrCacheMismatch},
		{name: "bound, own marker, empty directory, cached content recorded", state: boundIdentity, cachedContent: true, ownMarker: true, wantErr: repository.ErrCacheMissing},
		{name: "bound, own marker, empty directory, part of a completing upload recorded", state: boundIdentity, uploadPart: model.MultipartStatusCompleting, ownMarker: true, wantErr: repository.ErrCacheMissing},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testDB(t)
			repos := repository.NewRepositories(database)
			input := repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159}
			if tt.state != noIdentity {
				identity, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
				if err != nil {
					t.Fatal(err)
				}
				if tt.ownMarker {
					input.CacheMarker = identity.CacheID
				}
				if tt.state == boundIdentity {
					if err := repos.DeploymentIdentity.ConfirmCacheBinding(t.Context(), identity.CacheID); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tt.records {
				if _, err := database.NewInsert().Model(&model.S3Account{AccessKey: "records", SecretKey: "secret", Role: "user"}).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if tt.cachedContent {
				bucket := seedBucket(t, database, "cached-content")
				now := time.Now().UTC()
				cached := &model.ObjectCache{ContentID: seedContent(t, repos, bucket.ID, "cached", 1), InCache: true, CreatedAt: now, UpdatedAt: now}
				if _, err := database.NewInsert().Model(cached).Exec(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if tt.uploadPart != "" {
				seedMultipartUpload(t, repos, seedBucket(t, database, "upload-part").ID, tt.uploadPart, 1)
			}
			if tt.marker != "" {
				input.CacheMarker = tt.marker
			}
			input.CacheHasContent = tt.content
			before := readIdentityRow(t, database)

			if _, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input); !errors.Is(err, tt.wantErr) {
				t.Fatalf("BindOrVerify error = %v, want %v", err, tt.wantErr)
			}
			if after := readIdentityRow(t, database); !after.equal(before) {
				t.Fatalf("identity after refusal = %+v, want %+v", after, before)
			}
		})
	}
}

func TestDeploymentIdentityCacheBindingIgnoresEvictedCacheRecords(t *testing.T) {
	database := testDB(t)
	repos := repository.NewRepositories(database)
	input := repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159}
	pending, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	bucket := seedBucket(t, database, "evicted-content")
	now := time.Now().UTC()
	evicted := &model.ObjectCache{ContentID: seedContent(t, repos, bucket.ID, "evicted", 1), InCache: false, CreatedAt: now, UpdatedAt: now}
	if _, err := database.NewInsert().Model(evicted).Exec(t.Context()); err != nil {
		t.Fatal(err)
	}

	got, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil || got.CacheID != pending.CacheID || got.CacheBoundAt != nil {
		t.Fatalf("BindOrVerify = %#v, %v; want the pending identity", got, err)
	}
	if row := readIdentityRow(t, database); row.count != 1 || row.cacheID != pending.CacheID || row.boundAt != nil {
		t.Fatalf("stored identity = %+v", row)
	}
}

func TestDeploymentIdentityCacheBindingIgnoresUploadsWithoutCachedParts(t *testing.T) {
	tests := []struct {
		name   string
		status model.MultipartStatus
		parts  int
	}{
		{name: "aborted upload with parts left", status: model.MultipartStatusAborted, parts: 1},
		{name: "completed upload with its parts", status: model.MultipartStatusCompleted, parts: 1},
		{name: "initiated upload without parts", status: model.MultipartStatusInitiated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testDB(t)
			repos := repository.NewRepositories(database)
			input := repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159}
			identity, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
			if err != nil {
				t.Fatal(err)
			}
			if err := repos.DeploymentIdentity.ConfirmCacheBinding(t.Context(), identity.CacheID); err != nil {
				t.Fatal(err)
			}
			seedMultipartUpload(t, repos, seedBucket(t, database, "uploads").ID, tt.status, tt.parts)
			before := readIdentityRow(t, database)

			input.CacheMarker = identity.CacheID
			got, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
			if err != nil || got.CacheID != identity.CacheID || got.CacheBoundAt == nil {
				t.Fatalf("BindOrVerify = %#v, %v; want the bound identity", got, err)
			}
			if after := readIdentityRow(t, database); !after.equal(before) {
				t.Fatalf("identity = %+v, want %+v", after, before)
			}
		})
	}
}

func seedMultipartUpload(t *testing.T, repos *repository.Repositories, bucketID int64, status model.MultipartStatus, parts int) {
	t.Helper()
	if err := repos.Multiparts.Create(t.Context(), &model.MultipartUpload{UploadID: "upload", BucketID: bucketID, Key: "upload", Status: status}); err != nil {
		t.Fatal(err)
	}
	for number := 1; number <= parts; number++ {
		if err := repos.Multiparts.CreatePart(t.Context(), &model.MultipartPart{UploadID: "upload", PartNumber: number, Size: 5, ETag: "etag"}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDeploymentIdentityCacheBindingConfirmsOnce(t *testing.T) {
	database := testDB(t)
	repos := repository.NewRepositories(database)
	input := repository.BindDeploymentIdentityInput{Payer: "0x00000000000000000000000000000000000000a1", ChainID: 314159}
	pending, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !canonicalCacheID.MatchString(pending.CacheID) || pending.CacheBoundAt != nil {
		t.Fatalf("new identity = %#v", pending)
	}
	if row := readIdentityRow(t, database); row.count != 1 || row.cacheID != pending.CacheID || row.boundAt != nil {
		t.Fatalf("stored identity = %+v", row)
	}

	if err := repos.DeploymentIdentity.ConfirmCacheBinding(t.Context(), otherCacheID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("confirming another identifier = %v", err)
	}
	if row := readIdentityRow(t, database); row.boundAt != nil {
		t.Fatalf("identity after refused confirmation = %+v", row)
	}

	input.CacheMarker = pending.CacheID
	input.CacheHasContent = true
	bound, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil || bound.CacheID != pending.CacheID || bound.CacheBoundAt == nil {
		t.Fatalf("confirming through the marker = %#v, %v", bound, err)
	}
	if row := readIdentityRow(t, database); row.cacheID != pending.CacheID || row.boundAt == nil || !row.boundAt.Equal(*bound.CacheBoundAt) {
		t.Fatalf("stored identity after confirmation = %+v", row)
	}
	again, err := repos.DeploymentIdentity.BindOrVerify(t.Context(), input)
	if err != nil || again.CacheID != pending.CacheID || again.CacheBoundAt == nil || !again.CacheBoundAt.Equal(*bound.CacheBoundAt) {
		t.Fatalf("verifying a bound identity = %#v, %v", again, err)
	}
	if err := repos.DeploymentIdentity.ConfirmCacheBinding(t.Context(), pending.CacheID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("confirming a bound identity = %v", err)
	}
}
