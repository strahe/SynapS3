package app

import (
	"context"
	"fmt"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
)

// bindCacheDirectory refuses a cache directory that does not belong to the
// database and binds an unbound one. It writes the database first, the
// identity file second, and confirms the binding last.
func bindCacheDirectory(ctx context.Context, identities repository.DeploymentIdentityRepository, cacheDir, payer string, chainID int64) error {
	dir, err := cache.InspectDir(cacheDir)
	if err != nil {
		return fmt.Errorf("inspecting cache directory %s: %w", cacheDir, err)
	}
	identity, err := identities.BindOrVerify(ctx, repository.BindDeploymentIdentityInput{
		Payer: payer, ChainID: chainID, CacheMarker: dir.ID, CacheHasContent: dir.HasContent,
	})
	if err != nil {
		return fmt.Errorf("validating deployment identity: %w", err)
	}
	if identity.CacheBoundAt != nil {
		return nil
	}
	if err := completeCacheBinding(ctx, identities, cacheDir, identity.CacheID); err != nil {
		return fmt.Errorf("binding cache directory %s: %w", cacheDir, err)
	}
	return nil
}

func completeCacheBinding(ctx context.Context, identities repository.DeploymentIdentityRepository, cacheDir, cacheID string) error {
	if err := cache.WriteIdentity(cacheDir, cacheID); err != nil {
		return err
	}
	return identities.ConfirmCacheBinding(ctx, cacheID)
}
