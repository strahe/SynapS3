package app

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"

	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
)

func bindCacheDirectory(ctx context.Context, identities repository.DeploymentIdentityRepository, cacheDir, payer string, chainID int64, logger *slog.Logger) (*cache.BoundDirectory, error) {
	root, err := filepath.Abs(cacheDir)
	if err != nil {
		return nil, fmt.Errorf("resolving cache root %s: %w", cacheDir, err)
	}
	dir, err := cache.InspectDir(root)
	if err != nil {
		return nil, fmt.Errorf("inspecting cache directory %s: %w", root, err)
	}
	identity, err := identities.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{
		Payer: payer, ChainID: chainID, CacheMarker: dir.ID, CacheHasContent: dir.HasContent,
	})
	if err != nil {
		return nil, fmt.Errorf("validating deployment identity: %w", err)
	}
	bound := &cache.BoundDirectory{Root: root, ID: identity.CacheID}
	switch {
	case identity.CacheBoundAt != nil && dir.ID != "":
		return bound, nil
	case identity.CacheBoundAt != nil:
		bound.ID = uuid.NewString()
		prepared, err := cache.PrepareIdentity(root, bound.ID)
		if err != nil {
			return nil, fmt.Errorf("preparing replacement cache: %w", err)
		}
		defer prepared.Discard()
		if err := prepared.CheckReplacement(); err != nil {
			return nil, fmt.Errorf("checking replacement cache: %w", err)
		}
		if err := identities.ReplaceCache(ctx, identity.CacheID, bound.ID); err != nil {
			return nil, fmt.Errorf("replacing cache binding: %w", err)
		}
		logger.Warn("cache binding replaced and incomplete multipart uploads cancelled", "cacheDir", root)
		if err := prepared.Publish(); err != nil {
			return nil, fmt.Errorf("publishing cache identity: %w", err)
		}
	case dir.ID != "":
		// A previous process may have published the file but not synced the directory.
		if err := cache.SyncIdentityDir(root); err != nil {
			return nil, err
		}
	default:
		if err := cache.WriteIdentity(root, bound.ID); err != nil {
			return nil, fmt.Errorf("writing cache identity: %w", err)
		}
	}
	if err := identities.ConfirmCacheBinding(ctx, bound.ID); err != nil {
		return nil, err
	}
	return bound, nil
}
