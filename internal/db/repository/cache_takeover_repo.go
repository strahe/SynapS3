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

const CacheLossMessage = "The encrypted data was lost with the cache."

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
	// Rebind clears residency, records lost encrypted uploads, and aborts
	// incomplete multipart uploads. Repeating it leaves the same state.
	Rebind(ctx context.Context, cacheID string) error
	CanCancelUpload(ctx context.Context, contentID int64) (bool, error)
	// LockLostUpload rechecks the loss in the worker's settlement transaction.
	LockLostUpload(ctx context.Context, contentID int64) error
}

type BunCacheTakeoverRepo struct{ db bun.IDB }

var _ CacheTakeoverRepository = (*BunCacheTakeoverRepo)(nil)

func lostOnTakeoverSQL(contentID string) string {
	return "EXISTS (SELECT 1 FROM object_cache AS cache_loss WHERE cache_loss.content_id = " + contentID + " AND cache_loss.lost_on_takeover)"
}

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

// Any generation of a copy may still hold the data. Store can have a
// checkpoint before the first attempt is counted, including on an older task.
const unstartedEncryptedUpload = `
	c.plaintext_size IS NOT NULL AND c.accepted_at IS NULL AND c.piece_cid IS NULL
	AND EXISTS (SELECT 1 FROM buckets b WHERE b.id = c.bucket_id AND b.encryption_group_key_id IS NOT NULL)
	AND EXISTS (SELECT 1 FROM object_versions v WHERE v.content_id = c.id)
	AND NOT EXISTS (
		SELECT 1 FROM storage_copies sc WHERE sc.content_id = c.id AND (
			sc.status NOT IN ('pending', 'failed') OR sc.commit_request_id IS NOT NULL
			OR sc.piece_id IS NOT NULL OR sc.retrieval_url IS NOT NULL
			OR sc.ingress_store_attempt > 0 OR sc.ingress_bytes_transferred > 0
			OR EXISTS (
				SELECT 1 FROM tasks t WHERE t.subject_type = 'storage_copy'
				  AND t.subject_key = sc.id::text AND t.checkpoint_json IS NOT NULL
			)
		)
	)
	AND NOT EXISTS (SELECT 1 FROM storage_pull_attempts p WHERE p.content_id = c.id AND p.resolved_at IS NULL)
	AND NOT EXISTS (SELECT 1 FROM storage_commit_request_pieces p WHERE p.content_id = c.id)
	AND NOT EXISTS (SELECT 1 FROM storage_replacement_items i WHERE i.content_id = c.id AND i.status IN ('pending', 'attention'))`

func (r *BunCacheTakeoverRepo) CanCancelUpload(ctx context.Context, contentID int64) (bool, error) {
	lost, err := r.db.NewSelect().TableExpr("storage_contents AS c").
		Where("c.id = ?", contentID).
		Where(lostOnTakeoverSQL("c.id")).
		Where(unstartedEncryptedUpload).Exists(ctx)
	if err != nil {
		return false, fmt.Errorf("checking lost upload: %w", err)
	}
	return lost, nil
}

func (r *BunCacheTakeoverRepo) LockLostUpload(ctx context.Context, contentID int64) error {
	if _, err := lockCacheEntry(ctx, r.db, contentID); err != nil {
		return err
	}
	if err := lockStorageContentForCopyMutation(ctx, r.db, contentID); err != nil {
		return err
	}
	lost, err := r.CanCancelUpload(ctx, contentID)
	if err != nil {
		return err
	}
	if !lost {
		return ErrConflict
	}
	return nil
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
		// Copies waiting for their data set have no task to settle them.
		if _, err := db.NewRaw(`WITH cleared AS (
				UPDATE object_cache AS cache
				SET in_cache = false, cache_presence_generation = cache_presence_generation + 1,
				    lost_on_takeover = (`+unstartedEncryptedUpload+`), updated_at = ?
				FROM storage_contents AS c
				WHERE cache.content_id = c.id AND cache.in_cache
				RETURNING cache.content_id, cache.lost_on_takeover
			)
			UPDATE storage_copies AS sc
			SET status = ?, last_error = ?, updated_at = ?
			FROM cleared
			WHERE sc.content_id = cleared.content_id AND cleared.lost_on_takeover
			  AND sc.status = ? AND sc.active_task_id IS NULL`,
			now, model.StorageCopyStatusFailed, CacheLossMessage, now, model.StorageCopyStatusPending).Exec(ctx); err != nil {
			return fmt.Errorf("clearing cache presence and closing lost uploads: %w", err)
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
