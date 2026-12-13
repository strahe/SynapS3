package repository

import (
	"context"
	"fmt"

	"github.com/uptrace/bun"
)

// Repositories aggregates all repository implementations, providing a single
// dependency for service/backend layers.  The WithTx helper executes a callback
// inside a database transaction with a clone of Repositories backed by the tx.
type Repositories struct {
	AdminSessions       AdminSessionRepository
	DeploymentIdentity  DeploymentIdentityRepository
	Buckets             BucketRepository
	S3Accounts          S3AccountRepository
	Objects             ObjectRepository
	Contents            StorageContentRepository
	Replacements        StorageReplacementRepository
	StorageCleanup      StorageCleanupRepository
	StorageRemoval      StorageRemovalRepository
	Tasks               TaskRepository
	TaskSchedules       TaskScheduleRepository
	CacheEvictions      CacheEvictionRepository
	CacheLocal          CacheLocalRepository
	CacheTakeover       CacheTakeoverRepository
	Multiparts          MultipartUploadRepository
	WalletOperations    WalletOperationRepository
	Observability       ObservabilityRepository
	ProviderUploadSpeed ProviderUploadSpeedRepository

	db bun.IDB
}

// NewRepositories constructs a Repositories with concrete Bun-backed implementations.
func NewRepositories(db bun.IDB) *Repositories {
	return &Repositories{
		AdminSessions:       &BunAdminSessionRepo{db: db},
		DeploymentIdentity:  &BunDeploymentIdentityRepo{db: db},
		Buckets:             &BunBucketRepo{db: db},
		S3Accounts:          &BunS3AccountRepo{db: db},
		Objects:             &BunObjectRepo{db: db},
		Contents:            &BunStorageContentRepo{db: db},
		Replacements:        &BunStorageReplacementRepo{db: db},
		StorageCleanup:      &BunStorageCleanupRepo{db: db},
		StorageRemoval:      &BunStorageRemovalRepo{db: db},
		Tasks:               &BunTaskRepo{db: db},
		TaskSchedules:       &BunTaskScheduleRepo{db: db},
		CacheEvictions:      &BunCacheEvictionRepo{db: db},
		CacheLocal:          NewBunCacheLocalRepo(db),
		CacheTakeover:       &BunCacheTakeoverRepo{db: db},
		Multiparts:          &BunMultipartRepo{db: db},
		WalletOperations:    &BunWalletOperationRepo{db: db},
		Observability:       &BunObservabilityRepo{db: db},
		ProviderUploadSpeed: &BunProviderUploadSpeedRepo{db: db},
		db:                  db,
	}
}

// IsTransaction identifies repositories backed by the caller's Bun transaction.
func (r *Repositories) IsTransaction() bool {
	if r == nil {
		return false
	}
	_, ok := r.db.(bun.Tx)
	return ok
}

// WithTx runs fn inside a database transaction.  The callback receives a
// *Repositories whose repository implementations are all backed by the same tx.
// If fn returns nil the transaction is committed; otherwise it is rolled back.
// fn uses only txRepos and makes no provider or other network call. Take
// process locks, such as cache gate holds, before calling WithTx, never inside
// fn; only a cache file delete may lock inside it.
func (r *Repositories) WithTx(ctx context.Context, fn func(txRepos *Repositories) error) error {
	bunDB, ok := r.db.(*bun.DB)
	if !ok {
		return fmt.Errorf("WithTx requires *bun.DB, got %T", r.db)
	}

	return runRepositoryTx(ctx, bunDB, func(ctx context.Context, tx bun.Tx) error {
		txRepos := NewRepositories(tx)
		return fn(txRepos)
	})
}
