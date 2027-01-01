package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/strahe/synaps3/internal/model"
	"github.com/uptrace/bun"
)

// BunMultipartRepo implements MultipartUploadRepository using Bun ORM.
type BunMultipartRepo struct {
	db bun.IDB
}

var _ MultipartUploadRepository = (*BunMultipartRepo)(nil)

func (r *BunMultipartRepo) Create(ctx context.Context, upload *model.MultipartUpload) error {
	if upload == nil {
		return fmt.Errorf("inserting multipart upload: %w", ErrInvalidInput)
	}
	if upload.Metadata == nil {
		upload.Metadata = map[string]string{}
	}
	metadata, err := json.Marshal(upload.SystemMetadata)
	if err != nil {
		return fmt.Errorf("encoding multipart system metadata: %w", err)
	}
	_, err = r.db.NewInsert().Model(upload).
		Value("system_metadata", "?::jsonb", string(metadata)).Exec(ctx)
	if err != nil {
		return fmt.Errorf("inserting multipart upload: %w", err)
	}
	return nil
}

func (r *BunMultipartRepo) GetByUploadID(ctx context.Context, uploadID string) (*model.MultipartUpload, error) {
	upload := new(model.MultipartUpload)
	err := r.db.NewSelect().
		Model(upload).
		Where("upload_id = ?", uploadID).
		Scan(ctx)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("selecting multipart upload: %w", err)
	}
	return upload, nil
}

func (r *BunMultipartRepo) ListFirstPartsOfInitiatedUploads(ctx context.Context, afterUploadID string, limit int) ([]model.MultipartPart, error) {
	var parts []model.MultipartPart
	err := r.db.NewRaw(`SELECT part.*
		FROM multipart_uploads AS upload
		CROSS JOIN LATERAL (
			SELECT * FROM multipart_parts WHERE upload_id = upload.upload_id
			ORDER BY part_number LIMIT 1
		) AS part
		WHERE upload.status = ? AND upload.upload_id > ?
		ORDER BY upload.upload_id LIMIT ?`, model.MultipartStatusInitiated, afterUploadID, limit).Scan(ctx, &parts)
	if err != nil {
		return nil, fmt.Errorf("listing first parts of initiated uploads: %w", err)
	}
	return parts, nil
}

func (r *BunMultipartRepo) ListByBucket(
	ctx context.Context,
	bucketID int64,
	prefix, keyMarker, uploadIDMarker string,
	maxUploads int,
) ([]model.MultipartUpload, error) {
	var uploads []model.MultipartUpload
	keyExpr := keyOrderExpr("key")
	q := r.db.NewSelect().
		Model(&uploads).
		Where("bucket_id = ?", bucketID).
		Where("status = ?", model.MultipartStatusInitiated).
		OrderExpr(keyExpr + " ASC, upload_id ASC")

	if prefix != "" {
		q = applyCaseSensitivePrefixFilter(q, "key", prefix)
	}
	if keyMarker != "" {
		if uploadIDMarker != "" {
			q = q.Where("("+keyComparisonSQL("key", ">")+" OR ("+keyComparisonSQL("key", "=")+" AND upload_id > ?))", keyMarker, keyMarker, uploadIDMarker)
		} else {
			q = q.Where(keyComparisonSQL("key", ">"), keyMarker)
		}
	}
	if maxUploads > 0 {
		q = q.Limit(int64(maxUploads))
	}

	if err := q.Scan(ctx); err != nil {
		return nil, fmt.Errorf("listing multipart uploads: %w", err)
	}
	return uploads, nil
}

func (r *BunMultipartRepo) CountActiveByBucket(ctx context.Context, bucketID int64) (int64, error) {
	count, err := r.db.NewSelect().
		Model((*model.MultipartUpload)(nil)).
		Where("bucket_id = ?", bucketID).
		Where("status IN (?)", bun.List([]model.MultipartStatus{
			model.MultipartStatusInitiated,
			model.MultipartStatusCompleting,
		})).
		Count(ctx)
	if err != nil {
		return 0, fmt.Errorf("counting active multipart uploads by bucket: %w", err)
	}
	return int64(count), nil
}

// SetStatus atomically transitions a multipart upload from one status to another (CAS).
// Returns an error if the upload is not in the expected 'from' status.
func (r *BunMultipartRepo) SetStatus(ctx context.Context, uploadID string, from, to model.MultipartStatus) error {
	res, err := r.db.NewUpdate().
		Model((*model.MultipartUpload)(nil)).
		Set("status = ?", to).
		Set("updated_at = ?", time.Now()).
		Where("upload_id = ? AND status = ?", uploadID, from).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("updating multipart upload status: %w", err)
	}
	rows, _ := res.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("status transition %s→%s failed: upload %s not in expected state", from, to, uploadID)
	}
	return nil
}

func (r *BunMultipartRepo) Delete(ctx context.Context, uploadID string) error {
	_, err := r.db.NewDelete().
		Model((*model.MultipartUpload)(nil)).
		Where("upload_id = ?", uploadID).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("deleting multipart upload: %w", err)
	}
	return nil
}

// CreatePart upserts a part record. If the same (upload_id, part_number) exists,
// its bytes are replaced but created_at keeps the first upload's time: a
// re-uploaded part is the same part, not a new one.
func (r *BunMultipartRepo) CreatePart(ctx context.Context, part *model.MultipartPart) error {
	_, err := r.db.NewInsert().
		Model(part).
		On("CONFLICT (upload_id, part_number) DO UPDATE").
		Set("size = EXCLUDED.size").
		Set("e_tag = EXCLUDED.e_tag").
		Set("checksum = EXCLUDED.checksum").
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("upserting multipart part: %w", err)
	}
	return nil
}

func (r *BunMultipartRepo) GetParts(ctx context.Context, uploadID string, partNumberMarker, maxParts int) ([]model.MultipartPart, error) {
	var parts []model.MultipartPart
	q := r.db.NewSelect().
		Model(&parts).
		Where("upload_id = ?", uploadID).
		OrderExpr("part_number ASC")

	if partNumberMarker > 0 {
		q = q.Where("part_number > ?", partNumberMarker)
	}
	if maxParts > 0 {
		q = q.Limit(int64(maxParts))
	}

	if err := q.Scan(ctx); err != nil {
		return nil, fmt.Errorf("listing multipart parts: %w", err)
	}
	return parts, nil
}

func (r *BunMultipartRepo) GetPartsByNumbers(ctx context.Context, uploadID string, numbers []int) ([]model.MultipartPart, error) {
	var parts []model.MultipartPart
	err := r.db.NewSelect().
		Model(&parts).
		Where("upload_id = ?", uploadID).
		Where("part_number IN (?)", bun.List(numbers)).
		OrderExpr("part_number ASC").
		Scan(ctx)
	if err != nil {
		return nil, fmt.Errorf("selecting parts by numbers: %w", err)
	}
	return parts, nil
}

// ReleaseInterruptedCompletions returns every completing upload to initiated.
// A completion commits completed together with the version it creates, so an
// upload still completing when the process starts belongs to a completion that
// never finished; its parts are still on disk. bucket_id leads the only index
// on status, so the filter names it to let that index serve the scan.
func (r *BunMultipartRepo) ReleaseInterruptedCompletions(ctx context.Context) (int64, error) {
	res, err := r.db.NewUpdate().
		Model((*model.MultipartUpload)(nil)).
		Set("status = ?", model.MultipartStatusInitiated).
		Set("updated_at = ?", time.Now()).
		Where("bucket_id IN (SELECT id FROM buckets)").
		Where("status = ?", model.MultipartStatusCompleting).
		Exec(ctx)
	if err != nil {
		return 0, fmt.Errorf("releasing interrupted multipart completions: %w", err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("releasing interrupted multipart completions: %w", err)
	}
	return rows, nil
}

func (r *BunMultipartRepo) DeletePartsExcept(ctx context.Context, uploadID string, keep []int) error {
	query := r.db.NewDelete().
		Model((*model.MultipartPart)(nil)).
		Where("upload_id = ?", uploadID)
	if len(keep) > 0 {
		query = query.Where("part_number NOT IN (?)", bun.List(keep))
	}
	if _, err := query.Exec(ctx); err != nil {
		return fmt.Errorf("deleting unassembled multipart parts: %w", err)
	}
	return nil
}

func (r *BunMultipartRepo) DeleteParts(ctx context.Context, uploadID string) error {
	_, err := r.db.NewDelete().
		Model((*model.MultipartPart)(nil)).
		Where("upload_id = ?", uploadID).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("deleting multipart parts: %w", err)
	}
	return nil
}
