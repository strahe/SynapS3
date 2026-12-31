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

const CacheLossMessage = "The encrypted data is missing from the local cache."

var multipartInProgressStatuses = []model.MultipartStatus{model.MultipartStatusInitiated, model.MultipartStatusCompleting}

// lostOnTakeoverSQL identifies confirmed source loss on either the original or a replacement cache.
func lostOnTakeoverSQL(contentID string) string {
	return "EXISTS (SELECT 1 FROM object_cache AS cache_loss WHERE cache_loss.content_id = " + contentID + " AND cache_loss.lost_on_takeover)"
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

const unstartedUploadBucketQuery = `SELECT b.name FROM storage_contents AS c
	JOIN buckets AS b ON b.id = c.bucket_id
	WHERE c.id = ? AND ` + unstartedEncryptedUpload

func (r *BunCacheLocalRepo) UnstartedUploadBucket(ctx context.Context, contentID int64) (string, error) {
	var bucket string
	err := r.db.NewRaw(unstartedUploadBucketQuery, contentID).Scan(ctx, &bucket)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return bucket, err
}

// RecordUploadLoss rechecks transfer evidence while the caller holds the
// cache file absent through the task settlement transaction.
func (r *BunCacheLocalRepo) RecordUploadLoss(ctx context.Context, contentID int64) error {
	entry, err := lockCacheEntry(ctx, r.db, contentID)
	if err != nil {
		return err
	}
	if err := lockStorageContentForCopyMutation(ctx, r.db, contentID); err != nil {
		return err
	}
	bucket, err := r.UnstartedUploadBucket(ctx, contentID)
	if err != nil {
		return err
	}
	if bucket == "" {
		return ErrConflict
	}
	now := time.Now().UTC()
	if _, err := failUnownedLostCopies(r.db, now).Where("content_id = ?", contentID).Exec(ctx); err != nil {
		return err
	}
	if entry.LostOnTakeover {
		return nil
	}
	_, err = r.db.NewUpdate().Model((*model.ObjectCache)(nil)).
		Set("in_cache = false").
		Set("lost_on_takeover = true").
		Set("cache_presence_generation = cache_presence_generation + 1").
		Set("updated_at = ?", now).
		Where("content_id = ?", contentID).Exec(ctx)
	return err
}

func failUnownedLostCopies(db bun.IDB, now time.Time) *bun.UpdateQuery {
	return db.NewUpdate().Model((*model.StorageCopy)(nil)).
		Set("status = ?", model.StorageCopyStatusFailed).
		Set("last_error = ?", CacheLossMessage).
		Set("updated_at = ?", now).
		Where("status = ? AND active_task_id IS NULL", model.StorageCopyStatusPending)
}

func (r *BunDeploymentIdentityRepo) ReplaceCache(ctx context.Context, oldID, newID string) error {
	if newID == "" || oldID == newID {
		return ErrInvalidInput
	}
	now := time.Now()
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		result, err := db.NewUpdate().Model((*model.DeploymentIdentity)(nil)).
			Set("cache_id = ?", newID).
			Set("cache_bound_at = NULL").
			Where("id = 1 AND cache_id = ? AND cache_bound_at IS NOT NULL", oldID).
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("replacing the cache identifier: %w", err)
		}
		if rows, err := result.RowsAffected(); err != nil {
			return fmt.Errorf("replacing the cache identifier: %w", err)
		} else if rows == 0 {
			return ErrConflict
		}
		// A read may already have cleared in_cache. Copies waiting for a
		// data set have no active task to settle the loss.
		lost := db.NewRaw(`UPDATE object_cache AS cache
			SET in_cache = false, cache_presence_generation = cache_presence_generation + 1,
			    lost_on_takeover = true, updated_at = ?
			FROM storage_contents AS c
			WHERE cache.content_id = c.id
			  AND `+unstartedEncryptedUpload+`
			RETURNING cache.content_id`, now)
		if _, err := failUnownedLostCopies(db, now).With("lost", lost).TableExpr("lost").
			Where("storage_copy.content_id = lost.content_id").Exec(ctx); err != nil {
			return fmt.Errorf("closing lost encrypted uploads: %w", err)
		}
		if _, err := db.NewUpdate().Model((*model.ObjectCache)(nil)).
			Set("in_cache = false").
			Set("cache_presence_generation = cache_presence_generation + 1").
			Set("updated_at = ?", now).
			Where("in_cache").Exec(ctx); err != nil {
			return fmt.Errorf("clearing old cache presence: %w", err)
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
