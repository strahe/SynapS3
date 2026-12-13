package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/strahe/synaps3/internal/model"
	"github.com/uptrace/bun"
)

// ErrNoCacheToTakeOver reports a database with no recorded cache directory.
var ErrNoCacheToTakeOver = errors.New("this database has no recorded cache directory, so there is nothing to take over")

var multipartInProgressStatuses = []model.MultipartStatus{model.MultipartStatusInitiated, model.MultipartStatusCompleting}

// CacheLossReport lists what replacing a lost cache directory loses.
type CacheLossReport struct {
	Payer    string
	ChainID  int64
	CacheID  string
	Versions []LostObjectVersion
	Uploads  []LostMultipartUpload
}

// LostObjectVersion is a version whose content is recorded as cached and has
// no readable committed copy. AtProvider reports that a storage provider holds a copy of the content
// that is not confirmed yet.
type LostObjectVersion struct {
	Bucket     string    `bun:"bucket"`
	Key        string    `bun:"key"`
	VersionID  string    `bun:"version_id"`
	Size       int64     `bun:"size"`
	CreatedAt  time.Time `bun:"created_at"`
	AtProvider bool      `bun:"at_provider"`
}

// LostMultipartUpload is a multipart upload in progress.
type LostMultipartUpload struct {
	Bucket    string    `bun:"bucket"`
	Key       string    `bun:"key"`
	UploadID  string    `bun:"upload_id"`
	Parts     int64     `bun:"parts"`
	Bytes     int64     `bun:"bytes"`
	CreatedAt time.Time `bun:"created_at"`
}

type CacheTakeoverRepository interface {
	// LossReport lists the object versions whose content is recorded as cached
	// and has no readable committed copy, and the multipart uploads in
	// progress.
	LossReport(context.Context) (*CacheLossReport, error)
	// Rebind gives the database cacheID as an unconfirmed cache identifier,
	// records that no content is cached, and aborts the multipart uploads in
	// progress. Running it again leaves the same state.
	Rebind(ctx context.Context, cacheID string) error
}

type BunCacheTakeoverRepo struct{ db bun.IDB }

var _ CacheTakeoverRepository = (*BunCacheTakeoverRepo)(nil)

func (r *BunCacheTakeoverRepo) LossReport(ctx context.Context) (*CacheLossReport, error) {
	var identity model.DeploymentIdentity
	if err := r.db.NewSelect().Model(&identity).Where("id = 1").Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNoCacheToTakeOver
		}
		return nil, fmt.Errorf("reading deployment identity: %w", err)
	}
	report := &CacheLossReport{Payer: identity.Payer, ChainID: identity.ChainID, CacheID: identity.CacheID}
	err := r.db.NewRaw(`SELECT lost_bucket.name AS bucket, lost_version.key, lost_version.version_id,
			lost_version.size, lost_version.created_at,
			EXISTS (
				SELECT 1 FROM storage_copies AS parked_copy
				WHERE parked_copy.content_id = lost_version.content_id AND parked_copy.status IN (?, ?)
			) AS at_provider
		FROM object_versions AS lost_version
		JOIN buckets AS lost_bucket ON lost_bucket.id = lost_version.bucket_id
		WHERE EXISTS (
			SELECT 1 FROM object_cache AS lost_cache
			WHERE lost_cache.content_id = lost_version.content_id AND lost_cache.in_cache
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM storage_copies AS readable_copy
			JOIN storage_data_sets AS readable_data_set ON readable_data_set.id = readable_copy.storage_data_set_id
			WHERE readable_copy.content_id = lost_version.content_id
			  AND `+readableCommittedCopyPredicateSQL("readable_copy", "readable_data_set")+`
		  )
		ORDER BY lost_bucket.name, lost_version.key, lost_version.created_at, lost_version.version_id`,
		model.StorageCopyStatusPieceReady, model.StorageCopyStatusCommitting).Scan(ctx, &report.Versions)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("listing object versions without a readable copy: %w", err)
	}
	err = r.db.NewRaw(`SELECT upload_bucket.name AS bucket, open_upload.key, open_upload.upload_id, open_upload.created_at,
			count(upload_part.id) AS parts, COALESCE(sum(upload_part.size), 0)::bigint AS bytes
		FROM multipart_uploads AS open_upload
		JOIN buckets AS upload_bucket ON upload_bucket.id = open_upload.bucket_id
		LEFT JOIN multipart_parts AS upload_part ON upload_part.upload_id = open_upload.upload_id
		WHERE open_upload.status IN (?)
		GROUP BY upload_bucket.id, open_upload.upload_id
		ORDER BY upload_bucket.name, open_upload.key, open_upload.upload_id`,
		bun.List(multipartInProgressStatuses)).Scan(ctx, &report.Uploads)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("listing multipart uploads in progress: %w", err)
	}
	return report, nil
}

func (r *BunCacheTakeoverRepo) Rebind(ctx context.Context, cacheID string) error {
	now := time.Now()
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		result, err := db.NewUpdate().Model((*model.DeploymentIdentity)(nil)).
			Set("cache_id = ?", cacheID).
			Set("cache_bound_at = NULL").
			Where("id = 1").
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("replacing the cache identifier: %w", err)
		}
		if rows, err := result.RowsAffected(); err != nil {
			return fmt.Errorf("replacing the cache identifier: %w", err)
		} else if rows == 0 {
			return ErrNoCacheToTakeOver
		}
		if _, err := db.NewUpdate().Model((*model.ObjectCache)(nil)).
			Set("in_cache = ?", false).
			Set("cache_presence_generation = cache_presence_generation + 1").
			Set("updated_at = ?", now).
			Where("in_cache").
			Exec(ctx); err != nil {
			return fmt.Errorf("clearing cache presence: %w", err)
		}
		if _, err := db.NewRaw(`WITH aborted AS (
				UPDATE multipart_uploads SET status = ?, updated_at = ?
				WHERE status IN (?)
				RETURNING upload_id
			)
			DELETE FROM multipart_parts WHERE upload_id IN (SELECT upload_id FROM aborted)`,
			model.MultipartStatusAborted, now, bun.List(multipartInProgressStatuses)).Exec(ctx); err != nil {
			return fmt.Errorf("aborting multipart uploads: %w", err)
		}
		return nil
	})
}
