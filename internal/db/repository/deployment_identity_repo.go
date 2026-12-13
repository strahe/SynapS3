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
	ErrCacheMismatch              = errors.New("the cache directory belongs to another database; use the database and cache directory of the same deployment or backup")
	ErrCacheClaimed               = errors.New("the cache directory is empty but has the identity file of another database; if no other SynapS3 deployment uses this directory, remove the file .synaps3-cache-id from it and start SynapS3 again")
	ErrCacheMissing               = errors.New("the cache directory does not hold this database's cache; check that cache.dir points at the mounted cache volume, and only if the cache is lost, stop SynapS3 and run `synaps3 cache takeover`, which cannot be undone")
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
	// BindOrVerify returns an identity whose CacheBoundAt is nil when the
	// caller must write CacheID to the cache directory and then confirm it.
	BindOrVerify(context.Context, BindDeploymentIdentityInput) (*model.DeploymentIdentity, error)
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
		if err := db.NewRaw(`SELECT `+newDatabaseSQL+`,
			EXISTS (SELECT 1 FROM object_cache WHERE in_cache)
			OR EXISTS (
				SELECT 1 FROM multipart_uploads AS open_upload
				JOIN multipart_parts AS upload_part ON upload_part.upload_id = open_upload.upload_id
				WHERE open_upload.status IN (?)
			)`, bun.List(multipartInProgressStatuses)).
			Scan(ctx, &facts.NewDatabase, &facts.RecordsCachedContent); err != nil {
			return nil, fmt.Errorf("reading database records: %w", err)
		}
		action, err := decideCacheBinding(facts)
		if err != nil {
			return nil, err
		}
		switch action {
		case cacheBindingCreatePending:
			created, err := insertPendingDeploymentIdentity(ctx, db, input)
			if err != nil {
				return nil, err
			}
			if created == nil {
				continue
			}
			return created, nil
		case cacheBindingConfirm:
			boundAt, err := confirmCacheBinding(ctx, db, identity.CacheID)
			if err != nil {
				return nil, err
			}
			identity.CacheBoundAt = &boundAt
		}
		return identity, nil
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
	_, err := confirmCacheBinding(ctx, r.db, cacheID)
	return err
}

func confirmCacheBinding(ctx context.Context, db bun.IDB, cacheID string) (time.Time, error) {
	var boundAt time.Time
	err := db.NewRaw(`UPDATE deployment_identity SET cache_bound_at = ?
		WHERE id = 1 AND cache_id = ? AND cache_bound_at IS NULL
		RETURNING cache_bound_at`, time.Now().UTC(), cacheID).Scan(ctx, &boundAt)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrConflict
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("confirming cache binding: %w", err)
	}
	return boundAt, nil
}
