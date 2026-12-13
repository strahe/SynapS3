package app

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/uptrace/bun"
)

// ErrCacheTakeoverDirNotEmpty reports a cache directory that holds data, so it
// cannot replace a lost one.
var ErrCacheTakeoverDirNotEmpty = errors.New("the cache directory is not empty")

// CacheTakeoverOptions configures TakeOverCache. Confirm receives what the
// takeover loses and returns whether to go ahead.
type CacheTakeoverOptions struct {
	Database *bun.DB
	CacheDir string
	Confirm  func(*repository.CacheLossReport) (bool, error)
}

// TakeOverCache makes an empty cache directory the database's cache in place
// of a lost one. It returns false with nothing changed when Confirm declines.
// Its caller holds the database's instance lock.
func TakeOverCache(ctx context.Context, opts CacheTakeoverOptions) (applied bool, err error) {
	if opts.Database == nil || opts.Confirm == nil {
		return false, errors.New("cache takeover needs a database and a confirmation")
	}
	if strings.TrimSpace(opts.CacheDir) == "" {
		return false, errors.New("cache.dir must be non-empty")
	}
	dir, err := cache.InspectDir(opts.CacheDir)
	if err != nil && !errors.Is(err, cache.ErrInvalidIdentity) {
		return false, fmt.Errorf("inspecting cache directory %s: %w", opts.CacheDir, err)
	}
	if err != nil || dir.HasContent {
		return false, fmt.Errorf("%w: %s; point cache.dir at an empty directory, or remove everything in it, including hidden files",
			ErrCacheTakeoverDirNotEmpty, opts.CacheDir)
	}
	repos := repository.NewRepositories(opts.Database)
	report, err := repos.CacheTakeover.LossReport(ctx)
	if err != nil {
		return false, err
	}
	if dir.ID != "" && dir.ID != report.CacheID {
		return false, fmt.Errorf("%w: %s has the identity file of another database; if no other SynapS3 deployment uses this directory, remove everything in it, including hidden files, or point cache.dir at an empty directory",
			ErrCacheTakeoverDirNotEmpty, opts.CacheDir)
	}
	if confirmed, err := opts.Confirm(report); err != nil || !confirmed {
		return false, err
	}
	cacheID := uuid.NewString()
	if err := repos.CacheTakeover.Rebind(ctx, cacheID); err != nil {
		return false, err
	}
	if err := completeCacheBinding(ctx, repos.DeploymentIdentity, opts.CacheDir, cacheID); err != nil {
		return false, fmt.Errorf("binding cache directory %s: %w", opts.CacheDir, err)
	}
	return true, nil
}
