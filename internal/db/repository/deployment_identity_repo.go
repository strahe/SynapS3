package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/google/uuid"
	"github.com/strahe/synaps3/internal/model"
	"github.com/uptrace/bun"
)

var (
	ErrDeploymentIdentityMissing  = errors.New("database has business records but no deployment identity")
	ErrDeploymentIdentityMismatch = errors.New("database belongs to another Filecoin wallet or network")
	ErrCacheNotEmpty              = errors.New("the database is new but the cache directory already holds data; point database.dsn at the database this cache belongs to, or point cache.dir at an empty directory")
	ErrCacheMismatch              = errors.New("the cache ID on disk does not match the ID in the database. Use the cache directory that matches this database or backup")
	ErrCacheClaimed               = errors.New("the empty cache directory has an ID this database does not recognize. Check the database and cache mount or use a fresh empty directory")
	ErrCacheMissing               = errors.New("the cache directory does not hold this database's cache. Check the cache mount. Restore the matching .synaps3-cache-id file only after confirming this is the original cache directory")
)

// newDatabaseSQL holds while the database has no business records.
const newDatabaseSQL = `NOT EXISTS (SELECT 1 FROM s3_accounts)
	AND NOT EXISTS (SELECT 1 FROM buckets)
	AND NOT EXISTS (SELECT 1 FROM tasks)
	AND NOT EXISTS (SELECT 1 FROM task_schedules)
	AND NOT EXISTS (SELECT 1 FROM wallet_operations)
	AND NOT EXISTS (SELECT 1 FROM observability_collection_states)
	AND NOT EXISTS (SELECT 1 FROM observability_provider_states)
	AND NOT EXISTS (SELECT 1 FROM provider_profiles)
	AND NOT EXISTS (SELECT 1 FROM provider_tier_snapshots)
	AND NOT EXISTS (SELECT 1 FROM provider_upload_speed_tests)`

type BindDeploymentIdentityInput struct {
	Payer   string
	ChainID int64
	// CacheMarker is the identifier in the cache directory's identity file, or
	// empty when the directory has none.
	CacheMarker     string
	CacheHasContent bool
}

type DeploymentIdentityRepository interface {
	// BindOrVerify validates the directory. A bound identity with no
	// directory marker requires ReplaceCache before use.
	BindOrVerify(context.Context, BindDeploymentIdentityInput) (*model.DeploymentIdentity, error)
	ReplaceCache(ctx context.Context, oldID, newID string) error
	// ConfirmCacheBinding binds the pending identity with cacheID, and returns
	// ErrConflict when no such pending identity exists.
	ConfirmCacheBinding(ctx context.Context, cacheID string) error
}

type BunDeploymentIdentityRepo struct{ db bun.IDB }

var _ DeploymentIdentityRepository = (*BunDeploymentIdentityRepo)(nil)

func (r *BunDeploymentIdentityRepo) BindOrVerify(ctx context.Context, input BindDeploymentIdentityInput) (*model.DeploymentIdentity, error) {
	if !common.IsHexAddress(input.Payer) || common.HexToAddress(input.Payer) == (common.Address{}) || input.ChainID <= 0 {
		return nil, ErrInvalidInput
	}
	input.Payer = strings.ToLower(common.HexToAddress(input.Payer).Hex())
	var identity *model.DeploymentIdentity
	err := runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		var err error
		identity, err = bindOrVerifyDeploymentIdentity(ctx, db, input)
		return err
	})
	if err != nil {
		return nil, err
	}
	return identity, nil
}

func bindOrVerifyDeploymentIdentity(ctx context.Context, db bun.IDB, input BindDeploymentIdentityInput) (*model.DeploymentIdentity, error) {
	for {
		identity, err := lockDeploymentIdentity(ctx, db)
		if err != nil {
			return nil, err
		}
		if identity != nil && (identity.Payer != input.Payer || identity.ChainID != input.ChainID) {
			return nil, ErrDeploymentIdentityMismatch
		}
		facts := cacheBindingFacts{
			HasIdentity:   identity != nil,
			DirMarker:     input.CacheMarker,
			DirHasContent: input.CacheHasContent,
		}
		if identity != nil {
			facts.Bound = identity.CacheBoundAt != nil
			facts.CacheID = identity.CacheID
		}
		if identity == nil || (!facts.Bound && facts.DirHasContent) {
			if err := db.NewRaw("SELECT "+newDatabaseSQL).Scan(ctx, &facts.NewDatabase); err != nil {
				return nil, fmt.Errorf("reading database records: %w", err)
			}
		}
		if err := validateCacheBinding(facts); err != nil {
			return nil, err
		}
		if identity != nil {
			return identity, nil
		}
		created, err := insertPendingDeploymentIdentity(ctx, db, input)
		if created != nil || err != nil {
			return created, err
		}
	}
}

func lockDeploymentIdentity(ctx context.Context, db bun.IDB) (*model.DeploymentIdentity, error) {
	var identity model.DeploymentIdentity
	if err := db.NewSelect().Model(&identity).Where("id = 1").For("NO KEY UPDATE").Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading deployment identity: %w", err)
	}
	return &identity, nil
}

// insertPendingDeploymentIdentity returns nil when the database already has an
// identity or business records.
func insertPendingDeploymentIdentity(ctx context.Context, db bun.IDB, input BindDeploymentIdentityInput) (*model.DeploymentIdentity, error) {
	var identity model.DeploymentIdentity
	err := db.NewRaw(`INSERT INTO deployment_identity (id, payer, chain_id, cache_id, created_at)
		SELECT 1, ?, ?, ?, ?
		WHERE `+newDatabaseSQL+`
		ON CONFLICT (id) DO NOTHING
		RETURNING *`, input.Payer, input.ChainID, uuid.NewString(), time.Now().UTC()).Scan(ctx, &identity)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("binding deployment identity: %w", err)
	}
	return &identity, nil
}

func (r *BunDeploymentIdentityRepo) ConfirmCacheBinding(ctx context.Context, cacheID string) error {
	result, err := r.db.NewUpdate().Model((*model.DeploymentIdentity)(nil)).
		Set("cache_bound_at = ?", time.Now().UTC()).
		Where("id = 1 AND cache_id = ? AND cache_bound_at IS NULL", cacheID).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("confirming cache binding: %w", err)
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return ErrConflict
	}
	return nil
}
