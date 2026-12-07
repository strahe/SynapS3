package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/uptrace/bun"
)

// ListReleasableRefusedDataSets returns the bucket's current generations that
// bucket provisioning may end and plan again: the provider refused to create
// the data set, the create task failed for that reason, and nothing else
// depends on the generation.
func (r *BunStorageContentRepo) ListReleasableRefusedDataSets(ctx context.Context, bucketID int64) ([]model.StorageDataSet, error) {
	var rows []model.StorageDataSet
	if err := r.db.NewSelect().Model(&rows).
		Where("bucket_id = ? AND is_current AND creation_rejection IS NOT NULL", bucketID).
		OrderExpr("copy_index ASC").
		Scan(ctx); err != nil {
		return nil, fmt.Errorf("listing refused storage data sets: %w", err)
	}
	releasable := rows[:0]
	for i := range rows {
		ok, err := refusedDataSetReleasable(ctx, r.db, &rows[i])
		if err != nil {
			return nil, err
		}
		if ok {
			releasable = append(releasable, rows[i])
		}
	}
	return releasable, nil
}

// ReleaseRefusedDataSetSlot ends a refused generation so its slot can be
// planned again, and acknowledges its failed create task, which this settles.
// The caller holds the bucket lock. ErrConflict means the generation is no
// longer releasable.
func (r *BunStorageContentRepo) ReleaseRefusedDataSetSlot(ctx context.Context, id int64) error {
	const operation = "releasing refused storage data set slot"
	return r.runMaybeTx(ctx, func(db bun.IDB) error {
		row := new(model.StorageDataSet)
		if err := db.NewSelect().Model(row).Where("id = ?", id).For("UPDATE").Scan(ctx); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrConflict
			}
			return fmt.Errorf("%s: %w", operation, err)
		}
		ok, err := refusedDataSetReleasable(ctx, db, row)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		result, err := db.NewUpdate().Model((*model.StorageDataSet)(nil)).
			Set("status = ?", model.StorageDataSetStatusRetired).
			Set("is_current = ?", false).
			Set("ensure_task_id = NULL").
			Set("updated_at = ?", time.Now()).
			Where("id = ? AND is_current", id).
			Exec(ctx)
		if err := requireTaskFenceRows(result, err, operation); err != nil {
			return err
		}
		return (&BunTaskRepo{db: db}).AcknowledgeFailed(ctx, *row.EnsureTaskID)
	})
}

func refusedDataSetReleasable(ctx context.Context, db bun.IDB, binding *model.StorageDataSet) (bool, error) {
	if !binding.IsCurrent || binding.TxHash != nil || binding.ConfirmedTxHash != nil || binding.CreateStatusURL != nil || binding.CreationRejectionEvidence() == nil {
		return false, nil
	}
	task, err := failedInitializationOwner(ctx, db, binding)
	if errors.Is(err, storagereplacement.ErrSourceRunning) || errors.Is(err, storagereplacement.ErrSourceOutcomeUnknown) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// A manual retry that then failed for another reason leaves the earlier
	// refusal on the row, so the current failure decides.
	if task.FailureReason == nil || *task.FailureReason != storagepipeline.DataSetProviderRejectedFailure {
		return false, nil
	}
	var held bool
	err = db.NewRaw(`SELECT EXISTS (SELECT 1 FROM storage_copies WHERE storage_data_set_id = ?)
		OR EXISTS (SELECT 1 FROM storage_replacements WHERE source_data_set_id = ? OR target_data_set_id = ?)`,
		binding.ID, binding.ID, binding.ID).Scan(ctx, &held)
	if err != nil {
		return false, fmt.Errorf("checking refused storage data set dependants: %w", err)
	}
	return !held, nil
}

// ListDataSetCreationRejections returns the generations whose provider refused
// to create their data set at or after since.
func (r *BunStorageContentRepo) ListDataSetCreationRejections(ctx context.Context, since time.Time) ([]model.StorageDataSet, error) {
	var rows []model.StorageDataSet
	if err := r.db.NewSelect().Model(&rows).
		Where("creation_rejection IS NOT NULL").
		Where("(creation_rejection->>'rejected_at')::timestamptz >= ?", since).
		Scan(ctx); err != nil {
		return nil, fmt.Errorf("listing storage data set creation rejections: %w", err)
	}
	return rows, nil
}
